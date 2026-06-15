package dev.portfolio.syncbridge.model

import dev.portfolio.syncbridge.ingress.InboundSource
import java.time.Instant

data class SyncRequest(
    val id: Long,
    val type: String,
    val key: String,
    val createdAt: Instant,
    val status: SyncStatus = SyncStatus.WAITING,
    val tryCount: Int = 0,
    val scheduledDate: Instant = createdAt,
    val actions: List<SyncAction>,
    val externalId: String? = null,
    val source: InboundSource? = null,
)
