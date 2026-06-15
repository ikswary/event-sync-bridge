package dev.portfolio.syncbridge.ingress

import dev.portfolio.syncbridge.model.SyncRequest

interface InboundMapper {
    fun supports(source: InboundSource, eventType: String): Boolean

    fun map(message: InboundMessage): SyncRequest
}
