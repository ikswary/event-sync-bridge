package dev.portfolio.syncbridge.support

import dev.portfolio.syncbridge.ingress.InboundMapper
import dev.portfolio.syncbridge.ingress.InboundMessage
import dev.portfolio.syncbridge.ingress.InboundSource
import dev.portfolio.syncbridge.model.SyncAction
import dev.portfolio.syncbridge.model.SyncRequest
import java.time.Instant

fun inbound(
    source: InboundSource,
    externalId: String,
    eventType: String = "e",
    type: String = "A",
    key: String = "k",
    payload: Map<String, Any?> = emptyMap(),
    receivedAt: Instant = t0,
): InboundMessage = InboundMessage(
    source = source,
    externalId = externalId,
    eventType = eventType,
    type = type,
    key = key,
    payload = payload,
    receivedAt = receivedAt,
)

fun mapper(
    forSource: InboundSource,
    forEventType: String = "e",
    nextId: Long = 1,
): InboundMapper = object : InboundMapper {
    override fun supports(source: InboundSource, eventType: String): Boolean =
        source == forSource && eventType == forEventType
    override fun map(message: InboundMessage): SyncRequest = SyncRequest(
        id = nextId,
        type = message.type,
        key = message.key,
        createdAt = message.receivedAt,
        actions = listOf(SyncAction("x")),
        externalId = message.externalId,
        source = message.source,
    )
}
