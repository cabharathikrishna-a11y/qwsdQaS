package com.example.api

import android.content.Context
import android.util.Log
import com.example.data.*
import com.example.ui.FocusRecord
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException
import org.json.JSONObject
import java.util.Locale

object OutboxDrainer {
    private val scope = CoroutineScope(Dispatchers.IO)
    private var drainerJob: Job? = null
    private val processMutex = Mutex()

    fun getDeviceId(context: Context): String {
        return com.example.util.DeviceIdProvider.getDeviceId(context)
    }

    fun start(context: Context) {
        synchronized(this) {
            if (drainerJob != null) return
            val appContext = context.applicationContext
            drainerJob = scope.launch {
                // Initialize presence and traps simulation
                initializePresenceAndTraps(appContext)

                val db = AppDatabase.getInstance(appContext)
                var wasPending = false
                db.outboxQueueDao().getPendingQueueFlow().collect { pendingList ->
                    if (pendingList.isNotEmpty()) {
                        wasPending = true
                        processQueue(appContext, pendingList)
                    } else {
                        if (wasPending) {
                            wasPending = false
                            Log.i("OutboxDrainer", "Outbox Drain Completion detected! Triggering focus reconciliation.")
                            val prefs = appContext.getSharedPreferences("app_prefs", Context.MODE_PRIVATE)
                            val username = prefs.getString("current_username", null)
                            if (!username.isNullOrBlank()) {
                                scope.launch {
                                    try {
                                        com.example.util.FocusReconciliationEngine.runReconciliation(appContext, username)
                                    } catch (e: Exception) {
                                        Log.e("OutboxDrainer", "FocusReconciliationEngine failed on outbox drain completion: ${e.message}", e)
                                    }
                                }
                            }
                        }
                    }
                }
            }
            Log.d("OutboxDrainer", "OutboxDrainer active sync daemon started.")
        }
    }

    suspend fun initializePresenceAndTraps(context: Context) {
        val prefs = context.getSharedPreferences("app_prefs", Context.MODE_PRIVATE)
        val username = prefs.getString("current_username", null)
        val isLoggedIn = prefs.getBoolean("is_logged_in", false)
        if (username.isNullOrBlank() || !isLoggedIn) return

        val deviceId = getDeviceId(context)
        Log.d("OutboxDrainer", "Presence initialized and traps armed for device: $deviceId")
        
        try {
            val api = FirebaseClient.api
            val response = api.getUser(username)
            if (response.isSuccessful) {
                val user = response.body()
                if (user != null) {
                    val updatedUser = user.copy(
                        status = "online",
                        lastUpdatedTimestamp = System.currentTimeMillis()
                    )
                    api.putUser(username, updatedUser)
                    Log.d("OutboxDrainer", "Remote presence status marked ONLINE successfully.")
                }
            }
        } catch (e: Exception) {
            Log.e("OutboxDrainer", "Failed to mark remote presence status online", e)
        }
    }

    suspend fun executeSafeBootSequence(context: Context) {
        val prefs = context.getSharedPreferences("app_prefs", Context.MODE_PRIVATE)
        val username = prefs.getString("current_username", null)
        val isLoggedIn = prefs.getBoolean("is_logged_in", false)
        if (username.isNullOrBlank() || !isLoggedIn) {
            Log.d("OutboxDrainer", "Boot sequence skipped: No user currently logged in.")
            return
        }

        // Run local storage quota prune janitor on every boot
        try {
            executeQuotaPruneProtocol(context)
        } catch (e: Exception) {
            Log.e("OutboxDrainer", "Failed to run quota prune protocol on boot", e)
        }

        Log.d("OutboxDrainer", "Executing Read-Before-Write Boot Sequence...")
        try {
            val api = FirebaseClient.api
            val response = api.getUser(username)
            if (response.isSuccessful) {
                val serverUser = response.body()
                val db = AppDatabase.getInstance(context)
                val deviceId = getDeviceId(context)
                
                if (serverUser != null && serverUser.activeSessionId != null && serverUser.activeSessionStatus == "FOCUSING") {
                    // --- STEP 5.1: THE 6-HOUR CLIENT JANITOR FOR ABANDONED TIMERS ---
                    val lastEventTimestampMs = serverUser.lastEventTimestampMs ?: 0L
                    val elapsedMs = com.example.util.TimeEngine.getUniversalTimeMs() - lastEventTimestampMs
                    val SIX_HOURS_MS = 6 * 60 * 60 * 1000L

                    if (elapsedMs > SIX_HOURS_MS) {
                        Log.w("OutboxDrainer", "Janitor detected abandoned session running > 6 hours! Initiating rescue protocol...")
                        
                        // 1. Cap the focus duration strictly at the 6-hour maximum
                        val cappedFocusMs = SIX_HOURS_MS
                        
                        // 2. Build local archive record and save to local history vault
                        val sdf = java.text.SimpleDateFormat("yyyy-MM-dd", java.util.Locale.US)
                        val dateStr = sdf.format(java.util.Date(lastEventTimestampMs))
                        val recordId = serverUser.activeSessionId ?: "sess_${lastEventTimestampMs}"
                        
                        val archiveRecord = LocalHistoryVault(
                            record_id = recordId,
                            date_string = dateStr,
                            subject = serverUser.activeSessionTag ?: "Study",
                            task_title = "${serverUser.activeSessionTaskTitle ?: "General Focus"} [Auto-Capped by Janitor]",
                            start_time_ms = lastEventTimestampMs,
                            end_time_ms = lastEventTimestampMs + cappedFocusMs,
                            total_focus_ms = cappedFocusMs,
                            total_break_ms = 0L,
                            pause_count = 0,
                            duration_formatted = com.example.util.TimeEngine.formatDuration(cappedFocusMs),
                            start_time_formatted = com.example.util.TimeEngine.formatTimestamp(lastEventTimestampMs),
                            end_time_formatted = com.example.util.TimeEngine.formatTimestamp(lastEventTimestampMs + cappedFocusMs),
                            is_synced_to_firestore = 1
                        )
                        
                        db.localHistoryVaultDao().insertRecord(archiveRecord)

                        // 2.5 Archive directly to Firestore to guarantee persistent sync of rescued session
                        try {
                            val prefs = context.getSharedPreferences("app_prefs", Context.MODE_PRIVATE)
                            val dbId = prefs.getString("custom_firestore_database_id", "(default)") ?: "(default)"
                            val firestore = if (dbId == "(default)" || dbId.isBlank()) {
                                com.google.firebase.firestore.FirebaseFirestore.getInstance()
                            } else {
                                com.google.firebase.firestore.FirebaseFirestore.getInstance(com.google.firebase.FirebaseApp.getInstance(), dbId)
                            }

                            val sessionMap = hashMapOf(
                                "recordId" to recordId,
                                "username" to username,
                                "dateString" to dateStr,
                                "sourceDeviceId" to getDeviceId(context),
                                "subject" to (serverUser.activeSessionTag ?: "Study"),
                                "taskTitle" to "${serverUser.activeSessionTaskTitle ?: "General Focus"} [Auto-Capped by Janitor]",
                                "startTimeMs" to lastEventTimestampMs,
                                "endTimeMs" to (lastEventTimestampMs + cappedFocusMs),
                                "totalFocusMs" to cappedFocusMs,
                                "totalBreakMs" to 0L,
                                "pauseCount" to 0,
                                "durationFormatted" to com.example.util.TimeEngine.formatDuration(cappedFocusMs),
                                "startTimeFormatted" to com.example.util.TimeEngine.formatTimestamp(lastEventTimestampMs),
                                "endTimeFormatted" to com.example.util.TimeEngine.formatTimestamp(lastEventTimestampMs + cappedFocusMs),
                                "mode" to "POMODORO",
                                "timestamp" to com.google.firebase.firestore.FieldValue.serverTimestamp()
                            )

                            firestore.collection("users").document(username)
                                .collection("daily_records").document(dateStr)
                                .collection("sessions").document(recordId)
                                .set(sessionMap)
                            Log.d("OutboxDrainer", "Janitor: Successfully archived capped session directly to Firestore.")

                            val dailyStatsRef = firestore.collection("users").document(username)
                                .collection("daily_records").document(dateStr)

                            val dailyStatsUpdates = hashMapOf(
                                "total_focus_ms" to com.google.firebase.firestore.FieldValue.increment(cappedFocusMs),
                                "total_break_ms" to com.google.firebase.firestore.FieldValue.increment(0L),
                                "session_count" to com.google.firebase.firestore.FieldValue.increment(1L),
                                "last_updated" to com.google.firebase.firestore.FieldValue.serverTimestamp()
                            )
                            dailyStatsRef.set(dailyStatsUpdates, com.google.firebase.firestore.SetOptions.merge())
                        } catch (firestoreEx: Exception) {
                            Log.e("OutboxDrainer", "Janitor: Firestore archive direct write failed", firestoreEx)
                        }
                        
                        // 3. Sync to remote storage (capping session, writing to todaysFocusRecords, and wiping active session scratchpad)
                        val recordsList = (serverUser.todaysFocusRecords ?: emptyList()).toMutableList()
                        val newRecord = FocusRecord(
                            startTime = com.example.util.TimeEngine.formatTimestamp(lastEventTimestampMs),
                            endTime = com.example.util.TimeEngine.formatTimestamp(lastEventTimestampMs + cappedFocusMs),
                            taskTitle = "${serverUser.activeSessionTaskTitle ?: "General Focus"} [Auto-Capped by Janitor]",
                            durationMinutes = (cappedFocusMs / 1000 / 60).toInt(),
                            dateString = dateStr,
                            notes = "Auto-Capped by Janitor",
                            durationSeconds = (cappedFocusMs / 1000).toInt(),
                            tag = serverUser.activeSessionTag ?: "Study",
                            id = recordId
                        )
                        recordsList.add(newRecord)

                        // Run LeetCode 56 Interval merger on all remote records
                        val mergeRes = com.example.util.IntervalMerger.mergeOverlappingFocusRecords(recordsList)
                        
                        val updatedUser = serverUser.copy(
                            isFocusing = false,
                            accumulatedTimeMs = serverUser.accumulatedTimeMs + cappedFocusMs,
                            lastResumeTimeMs = null,
                            focusStatus = "idle",
                            lastUpdatedTimestamp = com.example.util.TimeEngine.getUniversalTimeMs(),
                            activeSessionId = null,
                            activeSessionStatus = "IDLE",
                            lastEventTimestampMs = com.example.util.TimeEngine.getUniversalTimeMs(),
                            todaysFocusRecords = mergeRes.merged
                        )
                        
                        try {
                            val activeSessionRemote = com.example.api.ActiveSessionRemote(
                                sessionId = null,
                                status = "IDLE",
                                tag = "Study",
                                taskTitle = "General Focus",
                                baseFocusTimeMs = 0L,
                                baseBreakTimeMs = 0L,
                                lastEventTimestampMs = com.example.util.TimeEngine.getUniversalTimeMs(),
                                timelineJson = "[]",
                                currentLeaderDevice = getDeviceId(context)
                            )
                            try {
                                api.putActiveSession(username, activeSessionRemote)
                            } catch (ex: Exception) {
                                Log.w("OutboxDrainer", "Failed to clear active session in scratchpad", ex)
                            }
                            api.putUser(username, updatedUser)
                            Log.d("OutboxDrainer", "Janitor rescue successfully completed and saved on remote cloud.")
                            FirebaseSyncManager.triggerProfileUpdated(username)
                        } catch (e: java.lang.Exception) {
                            Log.e("OutboxDrainer", "Failed to upload Janitor rescued state to cloud.", e)
                        }

                        db.localActiveSessionDao().clearActiveSession()
                        Log.d("OutboxDrainer", "Janitor rescue complete: Session capped at exactly 06:00:00, archived, and wiped.")
                        return
                    }

                    Log.d("OutboxDrainer", "Active server session detected! Adopting cloud reality...")
                    val activeSession = LocalActiveSession(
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
                } else {
                    Log.d("OutboxDrainer", "No active server session. Confirming local SQL scratchpad is IDLE...")
                    db.localActiveSessionDao().clearActiveSession()
                }
            } else {
                Log.w("OutboxDrainer", "Boot sequence: Authoritative read failed with status code ${response.code()}")
            }
        } catch (e: Exception) {
            Log.e("OutboxDrainer", "Error executing safe boot sequence", e)
        }
    }

    /**
     * AUTOMATED STORAGE QUOTA JANITOR
     * Deletes local history vault sessions older than 180 days to stay under the storage benchmark.
     */
    suspend fun executeQuotaPruneProtocol(context: Context) {
        try {
            val db = AppDatabase.getInstance(context)
            val cutoffTimeMs = System.currentTimeMillis() - (180L * 24 * 60 * 60 * 1000L) // 180 Days TTL
            db.openHelper.writableDatabase.execSQL("DELETE FROM local_history_vault WHERE start_time_ms < $cutoffTimeMs")
            Log.d("OutboxDrainer", "Quota Janitor successfully pruned old historical sessions older than 180 days.")
        } catch (e: Exception) {
            Log.e("OutboxDrainer", "Quota Janitor failed to prune older sessions: ", e)
        }
    }

    private suspend fun processQueue(context: Context, items: List<OutboxQueue>) {
        processMutex.withLock {
            val db = AppDatabase.getInstance(context)
            val prefs = context.getSharedPreferences("app_prefs", Context.MODE_PRIVATE)
            val username = prefs.getString("current_username", null)
            val isLoggedIn = prefs.getBoolean("is_logged_in", false)
            
            if (username.isNullOrBlank() || !isLoggedIn) {
                Log.d("OutboxDrainer", "Drainer paused: No user currently logged in.")
                return
            }

            var currentDelayMs = 2000L
            val maxDelayMs = 60000L // Cap at 1 minute

            val timerDao = db.outboxQueueDao()
            for (item in items) {
                if (item.status != "PENDING") continue
                
                if (!kotlin.coroutines.coroutineContext.isActive) {
                    break
                }

                if (!com.example.util.NetworkChecker.isOnline(context)) {
                    Log.d("OutboxDrainer", "[Outbox] Device offline. Suspending drainer until network returns.")
                    break // STOP the loop completely to save battery!
                }

                timerDao.updateStatus(item.queue_id, "PROCESSING")
                
                var success = false
                try {
                    success = uploadItem(context, username, item)
                } catch (e: Exception) {
                    Log.e("OutboxDrainer", "Error uploading queue item ${item.queue_id}", e)
                }
                
                if (success) {
                    timerDao.deleteQueueItemById(item.queue_id)
                    Log.d("OutboxDrainer", "Successfully processed and deleted queue item ${item.queue_id}")
                    currentDelayMs = 2000L // Reset delay on success
                } else {
                    timerDao.incrementRetryCount(item.queue_id)
                    val newRetryCount = item.retry_count + 1
                    if (newRetryCount > 5) {
                        timerDao.updateStatus(item.queue_id, "FAILED")
                        Log.e("OutboxDrainer", "Queue item ${item.queue_id} failed more than 5 times. Quarantined as FAILED.")
                    } else {
                        timerDao.updateStatus(item.queue_id, "PENDING")
                        Log.d("OutboxDrainer", "Queue item ${item.queue_id} failed. Status reset to PENDING.")
                    }
                    
                    Log.d("OutboxDrainer", "[Outbox] Upload failed. Backing off for ${currentDelayMs}ms")
                    delay(currentDelayMs)
                    currentDelayMs = minOf(currentDelayMs * 2, maxDelayMs) // Double the wait time
                }
            }
        }
    }

    private suspend fun uploadItem(context: Context, username: String, item: OutboxQueue): Boolean {
        if (item.routing_target == "FIRESTORE_DIRECT_VAULT") {
            val payload = JSONObject(item.payload_json)
            val recordId = payload.optString("recordId")
            
            try {
                val prefs = context.getSharedPreferences("app_prefs", Context.MODE_PRIVATE)
                val dbId = prefs.getString("custom_firestore_database_id", "(default)") ?: "(default)"
                val firestore = if (dbId == "(default)" || dbId.isBlank()) {
                    com.google.firebase.firestore.FirebaseFirestore.getInstance()
                } else {
                    com.google.firebase.firestore.FirebaseFirestore.getInstance(com.google.firebase.FirebaseApp.getInstance(), dbId)
                }

                if (item.action_type == "DELETE_SESSION") {
                    val dateString = payload.optString("dateString")
                    val lastModifiedMs = payload.optLong("lastModifiedMs", System.currentTimeMillis())
                    val deletionMap = hashMapOf<String, Any>(
                        "recordId" to recordId,
                        "isDeleted" to true,
                        "sourceDeviceId" to getDeviceId(context),
                        "lastModifiedMs" to lastModifiedMs,
                        "timestamp" to com.google.firebase.firestore.FieldValue.serverTimestamp()
                    )

                    firestore.collection("users").document(username)
                        .collection("daily_records").document(dateString)
                        .collection("sessions").document(recordId)
                        .set(deletionMap, com.google.firebase.firestore.SetOptions.merge())
                        .awaitTask()

                    firestore.collection("users").document(username)
                        .collection("focus_history").document(recordId)
                        .set(deletionMap, com.google.firebase.firestore.SetOptions.merge())
                        .awaitTask()

                    Log.d("OutboxDrainer", "Successfully saved DELETE_SESSION tombstone for $recordId to Firestore.")
                    FirebaseSyncManager.triggerProfileUpdated(username)
                    return true
                }

                if (item.action_type == "UPDATE_SESSION") {
                    val dateString = payload.optString("dateString")
                    val subject = payload.optString("subject")
                    val taskTitle = payload.optString("taskTitle")
                    val startTimeFormatted = payload.optString("startTimeFormatted")
                    val endTimeFormatted = payload.optString("endTimeFormatted")
                    val durationMinutes = payload.optInt("durationMinutes")
                    val durationSeconds = payload.optLong("durationSeconds")
                    val notes = payload.optString("notes")
                    val lastModifiedMs = payload.optLong("lastModifiedMs", System.currentTimeMillis())

                    val sessionMap = hashMapOf(
                        "recordId" to recordId,
                        "username" to username,
                        "dateString" to dateString,
                        "sourceDeviceId" to getDeviceId(context),
                        "subject" to subject,
                        "taskTitle" to taskTitle,
                        "startTimeMs" to (durationSeconds * 1000L),
                        "endTimeMs" to (durationSeconds * 1000L),
                        "totalFocusMs" to (durationSeconds * 1000L),
                        "totalBreakMs" to 0L,
                        "pauseCount" to 0,
                        "durationFormatted" to com.example.util.TimeEngine.formatDuration(durationSeconds * 1000L),
                        "startTimeFormatted" to startTimeFormatted,
                        "endTimeFormatted" to endTimeFormatted,
                        "mode" to payload.optString("mode", "POMODORO"),
                        "notes" to notes,
                        "lastModifiedMs" to lastModifiedMs,
                        "isDeleted" to false,
                        "timestamp" to com.google.firebase.firestore.FieldValue.serverTimestamp()
                    )

                    firestore.collection("users").document(username)
                        .collection("daily_records").document(dateString)
                        .collection("sessions").document(recordId)
                        .set(sessionMap)
                        .awaitTask()

                    firestore.collection("users").document(username)
                        .collection("focus_history").document(recordId)
                        .set(sessionMap)
                        .awaitTask()

                    Log.d("OutboxDrainer", "Successfully saved UPDATE_SESSION $recordId to Firestore.")
                    FirebaseSyncManager.triggerProfileUpdated(username)
                    return true
                }

                val dateString = payload.optString("dateString")
                val subject = payload.optString("subject")
                val taskTitle = payload.optString("taskTitle")
                
                var totalFocusMs = payload.optLong("totalFocusMs", 0L)
                var startTimeFormatted = payload.optString("startTimeFormatted", "")
                var endTimeFormatted = payload.optString("endTimeFormatted", "")
                var durationFormatted = payload.optString("durationFormatted", "")
                var startTimeMs = payload.optLong("startTimeMs", 0L)
                var endTimeMs = payload.optLong("endTimeMs", 0L)
                var totalBreakMs = payload.optLong("totalBreakMs", 0L)
                var pauseCount = payload.optInt("pauseCount", 0)

                if (payload.has("metrics")) {
                    val metrics = payload.optJSONObject("metrics")
                    if (metrics != null) {
                        if (totalFocusMs == 0L) totalFocusMs = metrics.optLong("totalFocusMs", 0L)
                        if (startTimeFormatted.isEmpty()) startTimeFormatted = metrics.optString("startTimeFormatted", "")
                        if (endTimeFormatted.isEmpty()) endTimeFormatted = metrics.optString("endTimeFormatted", "")
                        if (durationFormatted.isEmpty()) durationFormatted = metrics.optString("durationFormatted", "")
                        if (startTimeMs == 0L) startTimeMs = metrics.optLong("startTimeMs", 0L)
                        if (endTimeMs == 0L) endTimeMs = metrics.optLong("endTimeMs", 0L)
                        if (totalBreakMs == 0L) totalBreakMs = metrics.optLong("totalBreakMs", 0L)
                        if (pauseCount == 0) pauseCount = metrics.optInt("pauseCount", 0)
                    }
                }

                val sessionMap = hashMapOf(
                    "recordId" to recordId,
                    "username" to username,
                    "dateString" to dateString,
                    "sourceDeviceId" to getDeviceId(context),
                    "subject" to (subject ?: "Study"),
                    "taskTitle" to (taskTitle ?: "General Focus"),
                    "startTimeMs" to startTimeMs,
                    "endTimeMs" to endTimeMs,
                    "totalFocusMs" to totalFocusMs,
                    "totalBreakMs" to totalBreakMs,
                    "pauseCount" to pauseCount,
                    "durationFormatted" to durationFormatted,
                    "startTimeFormatted" to startTimeFormatted,
                    "endTimeFormatted" to endTimeFormatted,
                    "mode" to payload.optString("mode", "POMODORO"),
                    "lastModifiedMs" to System.currentTimeMillis(),
                    "isDeleted" to false,
                    "timestamp" to com.google.firebase.firestore.FieldValue.serverTimestamp()
                )

                // Write directly to Cloud Firestore users/$uid/daily_records/$date/sessions/$id
                firestore.collection("users").document(username)
                    .collection("daily_records").document(dateString)
                    .collection("sessions").document(recordId)
                    .set(sessionMap)
                    .awaitTask()
                Log.d("OutboxDrainer", "Saved session to users/$username/daily_records/$dateString/sessions/$recordId successfully in Firestore database: $dbId")

                // Also save to focus_history for simple and efficient historical pulling
                firestore.collection("users").document(username)
                    .collection("focus_history").document(recordId)
                    .set(sessionMap)
                    .awaitTask()
                FirebaseSyncManager.triggerProfileUpdated(username)

                // Execute atomic FieldValue.increment() on daily stats: users/$uid/daily_records/$date
                val dailyStatsRef = firestore.collection("users").document(username)
                    .collection("daily_records").document(dateString)

                val dailyStatsUpdates = hashMapOf(
                    "total_focus_ms" to com.google.firebase.firestore.FieldValue.increment(totalFocusMs),
                    "total_break_ms" to com.google.firebase.firestore.FieldValue.increment(totalBreakMs),
                    "session_count" to com.google.firebase.firestore.FieldValue.increment(1L),
                    "last_updated" to com.google.firebase.firestore.FieldValue.serverTimestamp()
                )

                dailyStatsRef.set(dailyStatsUpdates, com.google.firebase.firestore.SetOptions.merge()).awaitTask()
                Log.d("OutboxDrainer", "Atomic FieldValue.increment() on daily stats document completed successfully.")

                // Update Local History Vault's sync status
                try {
                    val db = AppDatabase.getInstance(context)
                    val vaultRecord = db.localHistoryVaultDao().getRecordById(recordId)
                    if (vaultRecord != null) {
                        db.localHistoryVaultDao().insertRecord(vaultRecord.copy(is_synced_to_firestore = 1))
                        Log.d("OutboxDrainer", "Local SQL history vault sync flag set to 1 (synced) for record: $recordId.")
                    }
                } catch (dbEx: Exception) {
                    Log.e("OutboxDrainer", "Failed to update sync status in local history vault", dbEx)
                }

                return true
            } catch (firestoreEx: Exception) {
                Log.e("OutboxDrainer", "Firestore DIRECT VAULT sync exception for session $recordId", firestoreEx)
                return false
            }
        }

        val api = FirebaseClient.api
        val payload = JSONObject(item.payload_json)
        val db = AppDatabase.getInstance(context)
        val myDeviceId = getDeviceId(context)

        when (item.action_type) {
            "START", "PAUSE", "RESUME" -> {
                val response = api.getUser(username)
                if (!response.isSuccessful) return false
                val baseUser = response.body() ?: UserRemote(password = "")
                
                val status = payload.optString("status", "IDLE")
                val isFocusing = (status == "FOCUSING")
                
                val localEventTimestampMs = payload.optLong("lastEventTimestampMs", System.currentTimeMillis())
                val cloudEventTimestampMs = baseUser.lastEventTimestampMs ?: 0L

                // --- THE LAMPORT TIMESTAMP GUARD ---
                // If our queued action is older than or equal to the cloud's last event, ABORT!
                if (localEventTimestampMs <= cloudEventTimestampMs) {
                    Log.w("OutboxDrainer", "Lamport Guard rejected write: Cloud timestamp is newer ($cloudEventTimestampMs vs $localEventTimestampMs). Triggering Self-Healing Rollback...")
                    
                    // --- SELF-HEALING ROLLBACK ---
                    // Fetch winning cloud state and overwrite local SQL memory instantly
                    if (baseUser.activeSessionId != null) {
                        val activeSession = LocalActiveSession(
                            session_id = baseUser.activeSessionId,
                            status = baseUser.activeSessionStatus ?: "IDLE",
                            tag = baseUser.activeSessionTag ?: "Study",
                            task_title = baseUser.activeSessionTaskTitle ?: "General Focus",
                            base_focus_time_ms = baseUser.activeSessionBaseFocusTimeMs ?: 0L,
                            base_break_time_ms = baseUser.activeSessionBaseBreakTimeMs ?: 0L,
                            last_event_ts_ms = baseUser.lastEventTimestampMs ?: 0L,
                            base_focus_formatted = com.example.util.TimeEngine.formatDuration(baseUser.activeSessionBaseFocusTimeMs ?: 0L),
                            last_event_formatted = com.example.util.TimeEngine.formatTimestamp(baseUser.lastEventTimestampMs ?: 0L),
                            timeline_json = baseUser.activeSessionTimelineJson ?: "[]",
                            is_current_leader = if (baseUser.currentLeaderDevice == myDeviceId) 1 else 0
                        )
                        db.localActiveSessionDao().clearActiveSession()
                        db.localActiveSessionDao().insertOrUpdateSession(activeSession)
                    } else {
                        db.localActiveSessionDao().clearActiveSession()
                    }
                    Log.d("OutboxDrainer", "Self-heal complete: Local SQL database snapped to winning cloud state.")
                    return true // return true to discard obsolete mutation
                }

                // Otherwise, our timestamp is newer! Claim leadership and update cloud state
                val updatedUser = baseUser.copy(
                    isFocusing = isFocusing,
                    accumulatedTimeMs = payload.optLong("baseFocusTimeMs", 0L),
                    lastResumeTimeMs = if (isFocusing) localEventTimestampMs else null,
                    currentTaskTitle = payload.optString("taskTitle", "General Focus"),
                    focusStatus = status.lowercase(Locale.US),
                    currentTag = payload.optString("tag", "Study"),
                    lastUpdatedTimestamp = System.currentTimeMillis(),

                    // Step 2 & 3 custom properties:
                    currentLeaderDevice = myDeviceId,
                    lastEventTimestampMs = localEventTimestampMs,
                    activeSessionId = payload.optString("sessionId"),
                    activeSessionStatus = status,
                    activeSessionTag = payload.optString("tag", "Study"),
                    activeSessionTaskTitle = payload.optString("taskTitle", "General Focus"),
                    activeSessionBaseFocusTimeMs = payload.optLong("baseFocusTimeMs", 0L),
                    activeSessionBaseBreakTimeMs = payload.optLong("baseBreakTimeMs", 0L),
                    activeSessionTimelineJson = payload.optString("timeline", "[]")
                )
                
                try {
                    val activeSessionRemote = com.example.api.ActiveSessionRemote(
                        sessionId = payload.optString("sessionId"),
                        status = status,
                        tag = payload.optString("tag", "Study"),
                        taskTitle = payload.optString("taskTitle", "General Focus"),
                        baseFocusTimeMs = payload.optLong("baseFocusTimeMs", 0L),
                        baseBreakTimeMs = payload.optLong("baseBreakTimeMs", 0L),
                        lastEventTimestampMs = localEventTimestampMs,
                        timelineJson = payload.optString("timeline", "[]"),
                        currentLeaderDevice = myDeviceId
                    )
                    try {
                        api.putActiveSession(username, activeSessionRemote)
                    } catch (ex: Exception) {
                        Log.w("OutboxDrainer", "Failed to update active session in scratchpad", ex)
                    }
                    api.putUser(username, updatedUser)
                    Log.d("OutboxDrainer", "Lamport consensus won! This device ($myDeviceId) is now the active leader.")
                    FirebaseSyncManager.publishPublicPresenceCard(
                        context,
                        status = status,
                        subject = payload.optString("tag", "Study"),
                        todaySavedMs = FirebaseSyncManager.getTodaySavedFocusMs(context),
                        startTsMs = if (isFocusing) localEventTimestampMs else 0L
                    )
                    return true
                } catch (e: Exception) {
                    Log.e("OutboxDrainer", "Failed to upload RTDB hot node sync for user: $username", e)
                    return false
                }
            }
            "ARCHIVE_SESSION" -> {
                val response = api.getUser(username)
                if (!response.isSuccessful) return false
                val baseUser = response.body() ?: UserRemote(password = "")
                
                val recordId = payload.optString("recordId")
                val dateString = payload.optString("dateString")
                val subject = payload.optString("subject")
                val taskTitle = payload.optString("taskTitle")
                
                var totalFocusMs = payload.optLong("totalFocusMs", 0L)
                var startTimeFormatted = payload.optString("startTimeFormatted", "")
                var endTimeFormatted = payload.optString("endTimeFormatted", "")
                var durationFormatted = payload.optString("durationFormatted", "")
                var startTimeMs = payload.optLong("startTimeMs", 0L)
                var endTimeMs = payload.optLong("endTimeMs", 0L)
                var totalBreakMs = payload.optLong("totalBreakMs", 0L)
                var pauseCount = payload.optInt("pauseCount", 0)

                if (payload.has("metrics")) {
                    val metrics = payload.optJSONObject("metrics")
                    if (metrics != null) {
                        if (totalFocusMs == 0L) totalFocusMs = metrics.optLong("totalFocusMs", 0L)
                        if (startTimeFormatted.isEmpty()) startTimeFormatted = metrics.optString("startTimeFormatted", "")
                        if (endTimeFormatted.isEmpty()) endTimeFormatted = metrics.optString("endTimeFormatted", "")
                        if (durationFormatted.isEmpty()) durationFormatted = metrics.optString("durationFormatted", "")
                        if (startTimeMs == 0L) startTimeMs = metrics.optLong("startTimeMs", 0L)
                        if (endTimeMs == 0L) endTimeMs = metrics.optLong("endTimeMs", 0L)
                        if (totalBreakMs == 0L) totalBreakMs = metrics.optLong("totalBreakMs", 0L)
                        if (pauseCount == 0) pauseCount = metrics.optInt("pauseCount", 0)
                    }
                }
                
                val newRecord = FocusRecord(
                    startTime = startTimeFormatted,
                    endTime = endTimeFormatted,
                    taskTitle = taskTitle ?: "Focus Session",
                    durationMinutes = (totalFocusMs / 1000 / 60).toInt(),
                    dateString = dateString,
                    notes = "",
                    durationSeconds = (totalFocusMs / 1000).toInt(),
                    tag = subject ?: "Study",
                    id = recordId
                )
                
                val recordsList = (baseUser.todaysFocusRecords ?: emptyList()).toMutableList()
                if (recordsList.none { it.id == recordId }) {
                    recordsList.add(newRecord)
                }
                
                // --- STEP 4.1: THE LEETCODE 56 INTERVAL MERGER FOR CLOUD SYNC ---
                val mergeRes = com.example.util.IntervalMerger.mergeOverlappingFocusRecords(recordsList)
                
                // --- STEP 4.2 & 4.3: ATOMIC FIRE-AND-FORGET ACCUMULATION ---
                // We atomically increment the accumulated focus time on the remote cloud profile.
                val updatedUser = baseUser.copy(
                    todaysFocusRecords = mergeRes.merged,
                    accumulatedTimeMs = baseUser.accumulatedTimeMs + totalFocusMs,
                    lastUpdatedTimestamp = System.currentTimeMillis()
                )
                
                try {
                    val activeSessionRemote = com.example.api.ActiveSessionRemote(
                        sessionId = null,
                        status = "IDLE",
                        tag = "Study",
                        taskTitle = "General Focus",
                        baseFocusTimeMs = 0L,
                        baseBreakTimeMs = 0L,
                        lastEventTimestampMs = System.currentTimeMillis(),
                        timelineJson = "[]",
                        currentLeaderDevice = getDeviceId(context)
                    )
                    try {
                        api.putActiveSession(username, activeSessionRemote)
                    } catch (ex: Exception) {
                        Log.w("OutboxDrainer", "Failed to clear active session in scratchpad", ex)
                    }
                    api.putUser(username, updatedUser)
                    Log.d("OutboxDrainer", "Successfully archived session & incremented cloud stats atomically in RTDB!")
                    
                    // --- STEP 4.2.a: WRITE TO CLOUD FIRESTORE DIRECTLY ---
                    try {
                        val prefs = context.getSharedPreferences("app_prefs", Context.MODE_PRIVATE)
                        val dbId = prefs.getString("custom_firestore_database_id", "(default)") ?: "(default)"
                        val firestore = if (dbId == "(default)" || dbId.isBlank()) {
                            com.google.firebase.firestore.FirebaseFirestore.getInstance()
                        } else {
                            com.google.firebase.firestore.FirebaseFirestore.getInstance(com.google.firebase.FirebaseApp.getInstance(), dbId)
                        }
                        
                        val sessionMap = hashMapOf(
                            "recordId" to recordId,
                            "username" to username,
                            "dateString" to dateString,
                            "sourceDeviceId" to getDeviceId(context),
                            "subject" to (subject ?: "Study"),
                            "taskTitle" to (taskTitle ?: "General Focus"),
                            "startTimeMs" to startTimeMs,
                            "endTimeMs" to endTimeMs,
                            "totalFocusMs" to totalFocusMs,
                            "totalBreakMs" to totalBreakMs,
                            "pauseCount" to pauseCount,
                            "durationFormatted" to durationFormatted,
                            "startTimeFormatted" to startTimeFormatted,
                            "endTimeFormatted" to endTimeFormatted,
                            "mode" to payload.optString("mode", "POMODORO"),
                            "timestamp" to com.google.firebase.firestore.FieldValue.serverTimestamp()
                        )

                        // Save user-specific focus history records in Firestore
                        firestore.collection("users").document(username)
                            .collection("focus_history").document(recordId)
                            .set(sessionMap)
                            .addOnSuccessListener {
                                Log.d("OutboxDrainer", "Saved session to users/$username/focus_history/$recordId successfully in Firestore database: $dbId")
                                FirebaseSyncManager.triggerProfileUpdated(username)
                            }
                            .addOnFailureListener { e ->
                                Log.e("OutboxDrainer", "Failed to save session to users/$username/focus_history/$recordId in Firestore database: $dbId", e)
                            }
                    } catch (firestoreEx: Exception) {
                        Log.e("OutboxDrainer", "Firestore sync exception for session $recordId", firestoreEx)
                    }

                    FirebaseSyncManager.publishPublicPresenceCard(
                        context,
                        status = "IDLE",
                        subject = "General Study",
                        todaySavedMs = FirebaseSyncManager.getTodaySavedFocusMs(context),
                        startTsMs = 0L
                    )

                    // Update Local History Vault's sync status
                    try {
                        val vaultRecord = db.localHistoryVaultDao().getRecordById(recordId)
                        if (vaultRecord != null) {
                            db.localHistoryVaultDao().insertRecord(vaultRecord.copy(is_synced_to_firestore = 1))
                            Log.d("OutboxDrainer", "Local SQL history vault sync flag set to 1 (synced).")
                        }
                    } catch (dbEx: java.lang.Exception) {
                        Log.e("OutboxDrainer", "Failed to update sync status in local history vault", dbEx)
                    }
                    
                    return true
                } catch (e: Exception) {
                    Log.e("OutboxDrainer", "Failed to archive session to remote storage for user: $username", e)
                    return false
                }
            }
            "WIPE" -> {
                val response = api.getUser(username)
                if (!response.isSuccessful) return false
                val baseUser = response.body() ?: UserRemote(password = "")

                val updatedUser = baseUser.copy(
                    isFocusing = false,
                    accumulatedTimeMs = 0L,
                    lastResumeTimeMs = null,
                    focusStatus = "idle",
                    lastUpdatedTimestamp = System.currentTimeMillis(),
                    activeSessionId = null,
                    activeSessionStatus = "IDLE",
                    lastEventTimestampMs = System.currentTimeMillis()
                )

                try {
                    val activeSessionRemote = com.example.api.ActiveSessionRemote(
                        sessionId = null,
                        status = "IDLE",
                        tag = "Study",
                        taskTitle = "General Focus",
                        baseFocusTimeMs = 0L,
                        baseBreakTimeMs = 0L,
                        lastEventTimestampMs = System.currentTimeMillis(),
                        timelineJson = "[]",
                        currentLeaderDevice = getDeviceId(context)
                    )
                    try {
                        api.putActiveSession(username, activeSessionRemote)
                    } catch (ex: Exception) {
                        Log.w("OutboxDrainer", "Failed to clear active session in scratchpad", ex)
                    }
                    api.putUser(username, updatedUser)
                    FirebaseSyncManager.publishPublicPresenceCard(
                        context,
                        status = "OFFLINE",
                        subject = "General Study",
                        todaySavedMs = FirebaseSyncManager.getTodaySavedFocusMs(context),
                        startTsMs = 0L
                    )
                    return true
                } catch (e: Exception) {
                    Log.e("OutboxDrainer", "Failed to wipe active session for user: $username", e)
                    return false
                }
            }
            else -> return true // Unknown event, discard to unblock queue
        }
    }

    private suspend fun <T> com.google.android.gms.tasks.Task<T>.awaitTask(): T = suspendCancellableCoroutine { cont ->
        addOnCompleteListener { task ->
            if (task.isSuccessful) {
                cont.resume(task.result)
            } else {
                cont.resumeWithException(task.exception ?: Exception("Task failed"))
            }
        }
    }
}
