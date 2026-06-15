package dev.portfolio.syncbridge.support

import dev.portfolio.syncbridge.ingress.InboundSink
import dev.portfolio.syncbridge.model.SyncRequest

class InMemoryInboundSink : InboundSink {
    val stored: MutableList<SyncRequest> = mutableListOf()

    override suspend fun admitIfAbsent(request: SyncRequest): Boolean {
        if (stored.any { it.externalId == request.externalId }) return false
        stored.add(request)
        return true
    }
}
