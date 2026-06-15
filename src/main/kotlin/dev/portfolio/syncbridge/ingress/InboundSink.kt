package dev.portfolio.syncbridge.ingress

import dev.portfolio.syncbridge.model.SyncRequest

interface InboundSink {
    suspend fun admitIfAbsent(request: SyncRequest): Boolean
}
