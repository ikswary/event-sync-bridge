package dev.portfolio.syncbridge.select

import dev.portfolio.syncbridge.model.SyncRequest
import java.time.Duration
import java.time.Instant

interface SyncRepository {
    suspend fun lockChunk(limit: Int, now: Instant, timeout: Duration): List<SyncRequest>

    suspend fun siblings(type: String, key: String): List<SyncRequest>
}
