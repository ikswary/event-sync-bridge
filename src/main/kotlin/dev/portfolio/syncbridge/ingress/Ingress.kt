package dev.portfolio.syncbridge.ingress

class Ingress(
    private val mappers: List<InboundMapper>,
    private val receiver: IdempotentReceiver,
) {
    suspend fun receive(message: InboundMessage) {
        val mapper = mappers.firstOrNull { it.supports(message.source, message.eventType) }
            ?: throw IllegalArgumentException(
                "no mapper supports source=${message.source} eventType=${message.eventType}",
            )
        receiver.admit(mapper.map(message))
    }
}
