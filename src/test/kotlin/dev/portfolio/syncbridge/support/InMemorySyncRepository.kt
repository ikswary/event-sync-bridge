package dev.portfolio.syncbridge.support

import dev.portfolio.syncbridge.model.SyncRequest
import dev.portfolio.syncbridge.model.SyncStatus
import dev.portfolio.syncbridge.select.SyncRepository
import java.time.Duration
import java.time.Instant

class InMemorySyncRepository(val store: MutableList<SyncRequest>) : SyncRepository {

    override suspend fun lockChunk(limit: Int, now: Instant, timeout: Duration): List<SyncRequest> =
        store.filter {
            (it.status == SyncStatus.WAITING && it.scheduledDate <= now) ||
                (it.status == SyncStatus.PROCESSING && it.scheduledDate < now.minus(timeout))
        }.sortedBy { it.scheduledDate }.take(limit)

    override suspend fun siblings(type: String, key: String): List<SyncRequest> =
        store.filter {
            it.type == type && it.key == key &&
                it.status in setOf(SyncStatus.WAITING, SyncStatus.PROCESSING)
        }
}
