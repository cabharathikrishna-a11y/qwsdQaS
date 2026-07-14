package com.example.api

import android.content.Context
import com.example.ui.FocusRecord
import com.example.util.FocusTimerManager
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.asStateFlow
import java.text.SimpleDateFormat
import java.util.*
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException
import kotlin.coroutines.suspendCoroutine

object FirebaseSyncManager {
    
    private val _friendsLiveStatus = MutableStateFlow<Map<String, UserRemote>>(emptyMap())
    val friendsLiveStatus = _friendsLiveStatus.asStateFlow()

    private val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())
    private var listenJob: Job? = null
    private var heartbeatJob: Job? = null

    fun getTodaySavedFocusMs(context: Context): Long {
        return try {
            val records = FocusTimerManager.loadFocusRecords(context)
            val todayStr = SimpleDateFormat("yyyy-MM-dd", Locale.US).format(Date())
            val seconds = records.sumOf {
                FocusTimerManager.getOverlapSecondsForDate(it, todayStr)
            }
            seconds * 1000L
        } catch (e: Exception) {
            android.util.Log.e("FirebaseSyncManager", "Failed to compute today's saved focus ms", e)
            0L
        }
    }

    fun publishPublicPresenceCard(context: Context, status: String, subject: String, todaySavedMs: Long, startTsMs: Long) {
        val prefs = context.getSharedPreferences("app_prefs", Context.MODE_PRIVATE)
        val username = prefs.getString("current_username", null)
        val isLoggedIn = prefs.getBoolean("is_logged_in", false)
        if (username.isNullOrBlank() || !isLoggedIn) return

        val isPublicPresenceVisible = prefs.getBoolean("public_presence_visible", true)

        scope.launch {
            try {
                val card = if (!isPublicPresenceVisible) {
                    PublicPresence(
                        status = "OFFLINE",
                        subject = "General Study",
                        todaySavedFocusMs = 0L,
                        todaySavedFormatted = "00:00:00",
                        lastStartTimestampMs = 0L,
                        lastUpdatedFormatted = SimpleDateFormat("HH:mm:ss", Locale.US).format(Date()),
                        online = false
                    )
                } else {
                    PublicPresence(
                        status = status,
                        subject = subject,
                        todaySavedFocusMs = todaySavedMs,
                        todaySavedFormatted = com.example.util.TimeEngine.formatDuration(todaySavedMs),
                        lastStartTimestampMs = if (status == "FOCUSING") startTsMs else 0L,
                        lastUpdatedFormatted = SimpleDateFormat("HH:mm:ss", Locale.US).format(Date()),
                        online = (status != "OFFLINE")
                    )
                }
                FirebaseClient.api.putPublicPresence(username, card)
                android.util.Log.d("FirebaseSyncManager", "Published public presence for $username: [${card.status}] studying ${card.subject} (GhostMode=${!isPublicPresenceVisible})")
            } catch (e: Exception) {
                android.util.Log.e("FirebaseSyncManager", "Failed to publish public presence card", e)
            }
        }
    }

    fun listenToFriends(context: Context, friendUsernames: List<String>) {
        listenJob?.cancel()
        listenJob = scope.launch {
            while (isActive) {
                try {
                    val response = FirebaseClient.api.getPublicPresenceList()
                    if (response.isSuccessful) {
                        val rawPresences = response.body() ?: emptyMap()
                        val mappedFriends = mutableMapOf<String, UserRemote>()
                        
                        friendUsernames.forEach { friend ->
                            val presence = rawPresences[friend] ?: PublicPresence(
                                status = "OFFLINE",
                                subject = "General Study",
                                todaySavedFocusMs = 0L,
                                lastStartTimestampMs = 0L,
                                online = false
                            )
                            
                            val isFocusing = (presence.status == "FOCUSING")
                            val userRemote = UserRemote(
                                password = "stub",
                                name = friend.replaceFirstChar { it.uppercase() },
                                nickname = friend.replaceFirstChar { it.uppercase() },
                                emoji = "👨‍💻",
                                isFocusing = isFocusing,
                                accumulatedTimeMs = presence.todaySavedFocusMs ?: 0L,
                                lastResumeTimeMs = if (isFocusing) (presence.lastStartTimestampMs ?: 0L) else null,
                                currentTaskTitle = presence.subject ?: "General Study",
                                todaysFocusRecords = emptyList(), // Avoid double counting
                                lastUpdatedTimestamp = System.currentTimeMillis(),
                                focusStatus = presence.status ?: "idle",
                                currentTag = presence.subject ?: "Study",
                                isGoogleUser = true,
                                status = presence.status ?: "idle"
                            )
                            mappedFriends[friend] = userRemote
                        }
                        _friendsLiveStatus.value = mappedFriends
                    }
                } catch (e: Exception) {
                    android.util.Log.e("FirebaseSyncManager", "Failed to fetch public presence map", e)
                }
                delay(5000) // Poll every 5 seconds
            }
        }
    }

    fun pushMyStatus(context: Context, myUsername: String, isFocusing: Boolean, currentTask: String) {
        val status = if (isFocusing) "FOCUSING" else "IDLE"
        val todaySavedMs = getTodaySavedFocusMs(context)
        val nowMs = com.example.util.TimeEngine.getUniversalTimeMs()
        publishPublicPresenceCard(context, status, currentTask, todaySavedMs, nowMs)
    }

    fun startPublicHeartbeatLoop(context: Context) {
        heartbeatJob?.cancel()
        heartbeatJob = scope.launch {
            while (isActive) {
                delay(60000) // fires every 60 seconds
                
                // GUARD 1: Is the timer actively running? If paused/idle, do NOT send a pulse!
                if (com.example.util.FocusTimerManager.currentStatus != "FOCUSING") {
                    android.util.Log.d("FirebaseSyncManager", "Heartbeat skipped: Timer is not actively focusing.")
                    continue
                }
                
                // GUARD 2: Is Wi-Fi/4G connected? If offline, do NOT wake the cellular radio!
                if (!com.example.util.NetworkChecker.isOnline(context)) {
                    android.util.Log.d("FirebaseSyncManager", "Heartbeat skipped: Device is offline.")
                    continue
                }

                try {
                    val db = com.example.data.AppDatabase.getInstance(context)
                    val activeSessionDao = db.localActiveSessionDao()
                    val activeSession = activeSessionDao.getActiveSession()
                    
                    if (activeSession != null && activeSession.status == "FOCUSING") {
                        val nowMs = com.example.util.TimeEngine.getUniversalTimeMs()
                        val elapsedDelta = nowMs - activeSession.last_event_ts_ms
                        
                        if (elapsedDelta >= 60000L) {
                            android.util.Log.d("FirebaseSyncManager", "Heartbeat pulse: Absorbing 60s unsaved delta into public base time...")
                            
                            val newSavedTotal = activeSession.base_focus_time_ms + elapsedDelta
                            val prefs = context.getSharedPreferences("app_prefs", Context.MODE_PRIVATE)
                            val username = prefs.getString("current_username", null)
                            val isLoggedIn = prefs.getBoolean("is_logged_in", false)
                            
                            if (!username.isNullOrBlank() && isLoggedIn) {
                                val todaySavedMs = getTodaySavedFocusMs(context) + elapsedDelta
                                
                                val card = PublicPresence(
                                    status = "FOCUSING",
                                    subject = activeSession.tag,
                                    todaySavedFocusMs = todaySavedMs,
                                    todaySavedFormatted = com.example.util.TimeEngine.formatDuration(todaySavedMs),
                                    lastStartTimestampMs = nowMs,
                                    lastUpdatedFormatted = SimpleDateFormat("HH:mm:ss", Locale.US).format(Date()),
                                    online = true
                                )
                                FirebaseClient.api.putPublicPresence(username, card)
                                
                                val updatedSession = activeSession.copy(
                                    base_focus_time_ms = newSavedTotal,
                                    last_event_ts_ms = nowMs
                                )
                                activeSessionDao.insertOrUpdateSession(updatedSession)
                                android.util.Log.d("FirebaseSyncManager", "Heartbeat pulse: SQL and Cloud presence successfully synchronized.")
                            }
                        }
                    }
                } catch (e: Exception) {
                    android.util.Log.e("FirebaseSyncManager", "Error in public heartbeat pulse", e)
                }
            }
        }
    }

    fun stopPublicHeartbeatLoop() {
        heartbeatJob?.cancel()
        heartbeatJob = null
    }

    fun stopListening(context: Context) {
        listenJob?.cancel()
        listenJob = null
    }

    suspend fun verifyCloudState(context: Context, username: String): Boolean {
        try {
            android.util.Log.d("FirebaseSyncManager", "Authoritative Boot Gate: Querying cloud active session for user: $username")
            val response = FirebaseClient.api.getUser(username)
            if (response.isSuccessful) {
                val serverUser = response.body()
                if (serverUser != null) {
                    val db = com.example.data.AppDatabase.getInstance(context)
                    if (serverUser.activeSessionId != null && serverUser.activeSessionStatus == "FOCUSING") {
                        val deviceId = com.example.api.OutboxDrainer.getDeviceId(context)
                        val activeSession = com.example.data.LocalActiveSession(
                            session_id = serverUser.activeSessionId,
                            status = serverUser.activeSessionStatus,
                            tag = serverUser.activeSessionTag ?: "Study",
                            task_title = serverUser.activeSessionTaskTitle ?: "General Focus",
                            base_focus_time_ms = serverUser.activeSessionBaseFocusTimeMs ?: 0L,
                            base_break_time_ms = serverUser.activeSessionBaseBreakTimeMs ?: 0L,
                            last_event_ts_ms = serverUser.lastEventTimestampMs ?: 0L,
                            base_focus_formatted = com.example.util.TimeEngine.formatDuration(serverUser.activeSessionBaseFocusTimeMs ?: 0L),
                            last_event_formatted = com.example.util.TimeEngine.formatTimestamp(serverUser.lastEventTimestampMs ?: 0L),
                            timeline_json = serverUser.activeSessionTimelineJson ?: "[]",
                            is_current_leader = if (serverUser.currentLeaderDevice == deviceId) 1 else 0
                        )
                        db.localActiveSessionDao().clearActiveSession()
                        db.localActiveSessionDao().insertOrUpdateSession(activeSession)
                        android.util.Log.d("FirebaseSyncManager", "Authoritative Boot Gate: Successfully adopted cloud active session: ${serverUser.activeSessionId}")
                    } else {
                        db.localActiveSessionDao().clearActiveSession()
                        android.util.Log.d("FirebaseSyncManager", "Authoritative Boot Gate: Cloud session is IDLE/empty. Overwrote local SQL scratchpad.")
                    }
                }
            } else {
                android.util.Log.w("FirebaseSyncManager", "Authoritative Boot Gate: API call failed with status code ${response.code()}")
            }
        } catch (e: Exception) {
            android.util.Log.e("FirebaseSyncManager", "Authoritative Boot Gate: Error reading cloud active session status", e)
        }
        return true
    }

    private var bellsRef: com.google.firebase.database.DatabaseReference? = null
    private var bellsListener: com.google.firebase.database.ValueEventListener? = null

    private var profileRef: com.google.firebase.database.DatabaseReference? = null
    private var profileListener: com.google.firebase.database.ValueEventListener? = null

    fun listenToBells(context: Context, username: String) {
        val url = com.example.api.FirebaseConfig.getDatabaseUrl(context)
        val database = com.google.firebase.database.FirebaseDatabase.getInstance(url)
        val ref = database.getReference("bells").child(username)
        bellsRef = ref

        val listener = object : com.google.firebase.database.ValueEventListener {
            override fun onDataChange(snapshot: com.google.firebase.database.DataSnapshot) {
                scope.launch {
                    try {
                        if (snapshot.exists()) {
                            val senderUsername = snapshot.child("senderUsername").getValue(String::class.java) ?: ""
                            val senderDisplayName = snapshot.child("senderDisplayName").getValue(String::class.java) ?: ""
                            val timestamp = snapshot.child("timestamp").getValue(Long::class.java) ?: 0L
                            val isProcessed = snapshot.child("isProcessed").getValue(Boolean::class.java) ?: false

                            val signal = BellSignal(
                                senderUsername = senderUsername,
                                senderDisplayName = senderDisplayName,
                                timestamp = timestamp,
                                isProcessed = isProcessed
                            )

                            if (!signal.isProcessed && signal.senderUsername != username) {
                                val prefs = context.getSharedPreferences("app_prefs", Context.MODE_PRIVATE)
                                val lastTimestamp = prefs.getLong("last_processed_bell_timestamp", 0L)
                                if (signal.timestamp > lastTimestamp) {
                                    prefs.edit().putLong("last_processed_bell_timestamp", signal.timestamp).apply()

                                    // Trigger hardware chime
                                    FocusTimerManager.playFriendReminderBellSound(context)

                                    // Trigger visual notification
                                    showBellNotification(context, signal)

                                    // Immediately flush the cloud inbox to 0 bytes
                                    try {
                                        FirebaseClient.api.putBellSignal(username, null)
                                        android.util.Log.d("FirebaseSyncManager", "Flushed cloud bell inbox to 0 bytes for $username.")
                                    } catch (writeErr: Exception) {
                                        android.util.Log.e("FirebaseSyncManager", "Failed to flush cloud bell signal: ${writeErr.message}")
                                    }
                                }
                            }
                        }
                    } catch (e: Exception) {
                        android.util.Log.e("FirebaseSyncManager", "Failed to process real-time bell update snapshot", e)
                    }
                }
            }

            override fun onCancelled(error: com.google.firebase.database.DatabaseError) {
                android.util.Log.w("FirebaseSyncManager", "Real-time bell listener cancelled: ${error.message}")
            }
        }
        ref.addValueEventListener(listener)
        bellsListener = listener
    }

    fun stopListeningToBells() {
        bellsListener?.let {
            bellsRef?.removeEventListener(it)
        }
        bellsListener = null
        bellsRef = null
        stopListeningToProfileUpdates()
    }

    fun listenToProfileUpdates(context: Context, username: String) {
        val url = com.example.api.FirebaseConfig.getDatabaseUrl(context)
        val database = com.google.firebase.database.FirebaseDatabase.getInstance(url)
        val ref = database.getReference("users").child(username).child("profileLastUpdatedTs")
        profileRef = ref

        val listener = object : com.google.firebase.database.ValueEventListener {
            override fun onDataChange(snapshot: com.google.firebase.database.DataSnapshot) {
                val serverTs = snapshot.getValue(Long::class.java) ?: 0L
                android.util.Log.d("FirebaseSyncManager", "profileLastUpdatedTs triggered. Server TS: $serverTs")
                if (serverTs > 0L) {
                    val prefs = context.getSharedPreferences("app_prefs", Context.MODE_PRIVATE)
                    val localTs = prefs.getLong("last_processed_profile_ts", 0L)
                    if (serverTs > localTs) {
                        prefs.edit().putLong("last_processed_profile_ts", serverTs).apply()
                        scope.launch {
                            try {
                                fetchAndApplyRemoteConfig(context, username, serverTs)
                            } catch (e: Exception) {
                                android.util.Log.e("FirebaseSyncManager", "Failed to fetch and apply remote config: ${e.message}", e)
                            }
                            try {
                                com.example.api.FirestoreHistoryPuller.pullHistory(context, username)
                            } catch (e: Exception) {
                                android.util.Log.e("FirebaseSyncManager", "Failed to pull firestore history on profile update: ${e.message}", e)
                            }
                        }
                    }
                }
            }

            override fun onCancelled(error: com.google.firebase.database.DatabaseError) {
                android.util.Log.w("FirebaseSyncManager", "profileLastUpdatedTs listener cancelled: ${error.message}")
            }
        }
        ref.addValueEventListener(listener)
        profileListener = listener
    }

    fun stopListeningToProfileUpdates() {
        profileListener?.let {
            profileRef?.removeEventListener(it)
        }
        profileListener = null
        profileRef = null
    }

    private suspend fun fetchAndApplyRemoteConfig(context: Context, username: String, serverTs: Long) {
        val prefs = context.getSharedPreferences("app_prefs", Context.MODE_PRIVATE)
        val dbId = prefs.getString("custom_firestore_database_id", "(default)") ?: "(default)"
        val firestore = if (dbId == "(default)" || dbId.isBlank()) {
            com.google.firebase.firestore.FirebaseFirestore.getInstance()
        } else {
            com.google.firebase.firestore.FirebaseFirestore.getInstance(com.google.firebase.FirebaseApp.getInstance(), dbId)
        }

        android.util.Log.d("FirebaseSyncManager", "Fetching remote configuration config for $username...")
        try {
            val docSnapshot = firestore.collection("users").document(username)
                .collection("timer").document("config")
                .get()
                .awaitTask()

            if (docSnapshot.exists()) {
                val data = docSnapshot.data ?: emptyMap<String, Any>()
                val editor = prefs.edit()
                
                // Parse and update standard timer config values in SharedPreferences
                if (data.containsKey("timer_duration")) {
                    val duration = (data["timer_duration"] as? Number)?.toInt() ?: 25
                    editor.putInt("timer_duration", duration)
                }
                if (data.containsKey("break_duration")) {
                    val breakDur = (data["break_duration"] as? Number)?.toInt() ?: 5
                    editor.putInt("break_duration", breakDur)
                }
                if (data.containsKey("long_break_duration")) {
                    val longBreakDur = (data["long_break_duration"] as? Number)?.toInt() ?: 15
                    editor.putInt("long_break_duration", longBreakDur)
                }
                if (data.containsKey("pomo_target")) {
                    val pomoTarget = (data["pomo_target"] as? Number)?.toInt() ?: 4
                    editor.putInt("pomo_target", pomoTarget)
                }
                if (data.containsKey("timer_sound_enabled")) {
                    val soundEnabled = data["timer_sound_enabled"] as? Boolean ?: true
                    editor.putBoolean("timer_sound_enabled", soundEnabled)
                }
                if (data.containsKey("bell_silent_mode_enabled")) {
                    val bellSilent = data["bell_silent_mode_enabled"] as? Boolean ?: false
                    editor.putBoolean("bell_silent_mode_enabled", bellSilent)
                }
                if (data.containsKey("timer_autostart_break")) {
                    val autoBreak = data["timer_autostart_break"] as? Boolean ?: true
                    editor.putBoolean("timer_autostart_break", autoBreak)
                }
                if (data.containsKey("timer_autostart_pomo")) {
                    val autoPomo = data["timer_autostart_pomo"] as? Boolean ?: true
                    editor.putBoolean("timer_autostart_pomo", autoPomo)
                }
                
                editor.putLong("last_processed_profile_ts", serverTs)
                editor.apply()
                android.util.Log.d("FirebaseSyncManager", "Remote configuration config fetched and applied successfully. Updated local timestamp anchor to $serverTs.")

                // Update FocusTimerManager settings
                try {
                    withContext(Dispatchers.Main) {
                        com.example.util.FocusTimerManager.reloadTimerSettingsFromPrefs(context)
                    }
                } catch (e: Exception) {
                    android.util.Log.e("FirebaseSyncManager", "Failed to reload FocusTimerManager settings", e)
                }
            } else {
                android.util.Log.d("FirebaseSyncManager", "No config document found at users/$username/timer/config.")
            }
        } catch (e: Exception) {
            android.util.Log.e("FirebaseSyncManager", "Error fetching config document from Firestore", e)
        }
    }

    private suspend fun <T> com.google.android.gms.tasks.Task<T>.awaitTask(): T = suspendCoroutine { cont ->
        addOnCompleteListener { task ->
            if (task.isSuccessful) {
                cont.resume(task.result)
            } else {
                cont.resumeWithException(task.exception ?: Exception("Task failed"))
            }
        }
    }

    private fun showBellNotification(context: Context, signal: BellSignal) {
        val notificationManager = context.getSystemService(Context.NOTIFICATION_SERVICE) as android.app.NotificationManager
        val bellChannelId = "friends_bell_channel"
        if (android.os.Build.VERSION.SDK_INT >= android.os.Build.VERSION_CODES.O) {
            val bellChannel = android.app.NotificationChannel(
                bellChannelId,
                "Friend Bell Reminders",
                android.app.NotificationManager.IMPORTANCE_HIGH
            ).apply {
                description = "Plays alert when friends ring your focus bell"
                enableLights(true)
                enableVibration(true)
            }
            notificationManager.createNotificationChannel(bellChannel)
        }

        val bellPendingIntent = android.app.PendingIntent.getActivity(
            context,
            9995,
            android.content.Intent(context, com.example.MainActivity::class.java).apply {
                flags = android.content.Intent.FLAG_ACTIVITY_SINGLE_TOP
                putExtra("SHOW_TIMER_PAGE", true)
            },
            if (android.os.Build.VERSION.SDK_INT >= android.os.Build.VERSION_CODES.M) {
                android.app.PendingIntent.FLAG_IMMUTABLE or android.app.PendingIntent.FLAG_UPDATE_CURRENT
            } else {
                android.app.PendingIntent.FLAG_UPDATE_CURRENT
            }
        )

        val senderName = if (!signal.senderDisplayName.isNullOrEmpty()) signal.senderDisplayName else signal.senderUsername
        val bellNotificationId = 10003
        val bellBuilder = androidx.core.app.NotificationCompat.Builder(context, bellChannelId)
            .setContentTitle("Session Reminder!")
            .setContentText("$senderName rang the bell to remind you to start your timer!")
            .setSmallIcon(com.example.R.drawable.ic_launcher_foreground)
            .setPriority(androidx.core.app.NotificationCompat.PRIORITY_HIGH)
            .setCategory(androidx.core.app.NotificationCompat.CATEGORY_ALARM)
            .setContentIntent(bellPendingIntent)
            .setAutoCancel(true)

        if (!com.example.util.SleepTimeHelper.isInSleepTime(context)) {
            notificationManager.notify(bellNotificationId, bellBuilder.build())
        }
    }

    fun triggerProfileUpdated(username: String) {
        if (username.isBlank()) return
        try {
            val rtdb = com.google.firebase.database.FirebaseDatabase.getInstance()
            rtdb.getReference("users")
                .child(username)
                .child("profileLastUpdatedTs")
                .setValue(com.google.firebase.database.ServerValue.TIMESTAMP)
                .addOnSuccessListener {
                    android.util.Log.d("FirebaseSyncManager", "Atomic ping: profileLastUpdatedTs updated.")
                }
        } catch (e: Exception) {
            android.util.Log.e("FirebaseSyncManager", "Failed to update profileLastUpdatedTs", e)
        }
    }

    fun publishTimerConfigAndSignal(context: Context, username: String) {
        if (username.isBlank()) return
        val prefs = context.getSharedPreferences("app_prefs", Context.MODE_PRIVATE)
        val dbId = prefs.getString("custom_firestore_database_id", "(default)") ?: "(default)"
        
        val firestore = if (dbId == "(default)" || dbId.isBlank()) {
            com.google.firebase.firestore.FirebaseFirestore.getInstance()
        } else {
            com.google.firebase.firestore.FirebaseFirestore.getInstance(com.google.firebase.FirebaseApp.getInstance(), dbId)
        }
        
        val timerDuration = prefs.getInt("timer_duration", 25)
        val breakDuration = prefs.getInt("break_duration", 5)
        val longBreakDuration = prefs.getInt("long_break_duration", 15)
        val pomoTarget = prefs.getInt("pomo_target", 4)
        val timerSoundEnabled = prefs.getBoolean("timer_sound_enabled", true)
        val bellSilentModeEnabled = prefs.getBoolean("bell_silent_mode_enabled", false)
        val timerAutostartBreak = prefs.getBoolean("timer_autostart_break", true)
        val timerAutostartPomo = prefs.getBoolean("timer_autostart_pomo", true)
        
        val configMap = hashMapOf(
            "timer_duration" to timerDuration,
            "break_duration" to breakDuration,
            "long_break_duration" to longBreakDuration,
            "pomo_target" to pomoTarget,
            "timer_sound_enabled" to timerSoundEnabled,
            "bell_silent_mode_enabled" to bellSilentModeEnabled,
            "timer_autostart_break" to timerAutostartBreak,
            "timer_autostart_pomo" to timerAutostartPomo,
            "lastModifiedMs" to System.currentTimeMillis()
        )
        
        val scope = kotlinx.coroutines.CoroutineScope(kotlinx.coroutines.Dispatchers.IO)
        scope.launch {
            try {
                firestore.collection("users").document(username)
                    .collection("timer").document("config")
                    .set(configMap)
                    .addOnSuccessListener {
                        android.util.Log.d("FirebaseSyncManager", "Timer config written to Firestore.")
                        triggerProfileUpdated(username)
                    }
                    .addOnFailureListener { e ->
                        android.util.Log.e("FirebaseSyncManager", "Failed to write timer config to Firestore", e)
                    }
            } catch (e: Exception) {
                android.util.Log.e("FirebaseSyncManager", "Error in publishTimerConfigAndSignal", e)
            }
        }
    }
}
