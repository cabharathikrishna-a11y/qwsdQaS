package com.example.util

import android.content.Context
import com.google.firebase.database.DataSnapshot
import com.google.firebase.database.DatabaseError
import com.google.firebase.database.FirebaseDatabase
import com.google.firebase.database.ValueEventListener
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale

object TimeEngine {
    @Volatile
    var serverTimeOffsetMs: Long = 0L
        private set

    fun initializeNtp(context: Context) {
        try {
            val url = com.example.api.FirebaseConfig.getDatabaseUrl(context.applicationContext)
            if (url.isNotEmpty()) {
                val database = FirebaseDatabase.getInstance(url)
                val offsetRef = database.getReference(".info/serverTimeOffset")
                offsetRef.addValueEventListener(object : ValueEventListener {
                    override fun onDataChange(snapshot: DataSnapshot) {
                        val offset = snapshot.getValue(Long::class.java) ?: 0L
                        serverTimeOffsetMs = offset
                        android.util.Log.d("TimeEngine", "NTP serverTimeOffsetMs updated: $serverTimeOffsetMs")
                    }

                    override fun onCancelled(error: DatabaseError) {
                        android.util.Log.e("TimeEngine", "NTP offset listener cancelled", error.toException())
                    }
                })
            }
        } catch (e: Exception) {
            android.util.Log.e("TimeEngine", "Failed to initialize NTP", e)
        }
    }

    fun getUniversalTimeMs(): Long {
        return System.currentTimeMillis() + serverTimeOffsetMs
    }

    /**
     * 1. DURATION FORMATTER: Converts raw integer milliseconds into HH:MM:SS
     * Used for: UI Countdown Timer, Base Focus Time, Break Duration
     * Example: 5415000 ms -> "01:30:15"
     */
    fun formatDuration(ms: Long): String {
        if (ms <= 0) return "00:00:00"
        
        val totalSeconds = ms / 1000
        val hours = totalSeconds / 3600
        val minutes = (totalSeconds % 3600) / 60
        val seconds = totalSeconds % 60
        
        return String.format(Locale.US, "%02d:%02d:%02d", hours, minutes, seconds)
    }

    /**
     * 2. TIMESTAMP FORMATTER: Converts a Unix Epoch timestamp into HH:MM:SS:MS
     * Used for: Event Logs, Start/End Timestamps, Lamport Audit Trail
     * Example: Date.now() -> "19:02:39:450"
     */
    fun formatTimestamp(timestampMs: Long): String {
        if (timestampMs <= 0) return "00:00:00:000"
        
        val date = Date(timestampMs)
        val sdf = SimpleDateFormat("HH:mm:ss:SSS", Locale.US)
        return sdf.format(date)
    }

    /**
     * LIVE DELTA CALCULATOR: Runs every 100ms in your UI loop
     * Computes exact elapsed time without modifying the saved database base.
     */
    fun calculateLiveElapsedMs(baseFocusMs: Long, lastEventTsMs: Long, status: String): Long {
        if (status != "FOCUSING" || lastEventTsMs <= 0) {
            return baseFocusMs // Clock is frozen (Paused or Idle)
        }
        val runningDelta = getUniversalTimeMs() - lastEventTsMs
        return baseFocusMs + runningDelta
    }

    /**
     * Get the epoch millisecond of midnight today.
     */
    fun getStartOfDayMs(): Long {
        val calendar = java.util.Calendar.getInstance()
        calendar.set(java.util.Calendar.HOUR_OF_DAY, 0)
        calendar.set(java.util.Calendar.MINUTE, 0)
        calendar.set(java.util.Calendar.SECOND, 0)
        calendar.set(java.util.Calendar.MILLISECOND, 0)
        return calendar.timeInMillis
    }
}
