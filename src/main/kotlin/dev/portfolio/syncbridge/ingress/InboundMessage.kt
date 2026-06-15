package dev.portfolio.syncbridge.ingress

import java.time.Instant

data class InboundMessage(
    val source: InboundSource,
    val externalId: String,
    val eventType: String,
    val type: String,
    val key: String,
    val payload: Map<String, Any?>,
    val receivedAt: Instant,
)
