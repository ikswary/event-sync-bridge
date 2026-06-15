package dev.portfolio.syncbridge.ingress

import dev.portfolio.syncbridge.model.SyncRequest

class IdempotentReceiver(private val sink: InboundSink) {
    suspend fun admit(request: SyncRequest): Boolean = sink.admitIfAbsent(request)
}
