package dev.portfolio.syncbridge.ingress

import dev.portfolio.syncbridge.support.InMemoryInboundSink
import dev.portfolio.syncbridge.support.inbound
import dev.portfolio.syncbridge.support.mapper
import dev.portfolio.syncbridge.support.t0
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.StringSpec
import io.kotest.matchers.shouldBe

class IngressTest : StringSpec({

    "EVENT and API converge on the same terminal path (mapper -> sink)" {
        val sink = InMemoryInboundSink()
        val ingress = Ingress(
            mappers = listOf(
                mapper(InboundSource.EVENT, nextId = 1),
                mapper(InboundSource.API, nextId = 2),
            ),
            receiver = IdempotentReceiver(sink),
        )

        ingress.receive(inbound(InboundSource.EVENT, externalId = "e1"))
        ingress.receive(inbound(InboundSource.API, externalId = "a1"))

        sink.stored.size shouldBe 2
        sink.stored.map { it.source } shouldBe listOf(InboundSource.EVENT, InboundSource.API)
    }

    "unsupported eventType throws IllegalArgumentException" {
        val ingress = Ingress(
            mappers = listOf(mapper(InboundSource.EVENT, forEventType = "known")),
            receiver = IdempotentReceiver(InMemoryInboundSink()),
        )
        shouldThrow<IllegalArgumentException> {
            ingress.receive(inbound(InboundSource.EVENT, externalId = "e1", eventType = "unknown"))
        }
    }

    "duplicate externalId is ignored (idempotent) — stored once" {
        val sink = InMemoryInboundSink()
        val ingress = Ingress(
            mappers = listOf(mapper(InboundSource.EVENT, nextId = 1)),
            receiver = IdempotentReceiver(sink),
        )

        ingress.receive(inbound(InboundSource.EVENT, externalId = "dup"))
        ingress.receive(inbound(InboundSource.EVENT, externalId = "dup"))

        sink.stored.size shouldBe 1
    }

    "mapper carries receivedAt onto createdAt (ordering axis unified with outbound)" {
        val sink = InMemoryInboundSink()
        val ingress = Ingress(
            mappers = listOf(mapper(InboundSource.EVENT, nextId = 1)),
            receiver = IdempotentReceiver(sink),
        )

        ingress.receive(inbound(InboundSource.EVENT, externalId = "e1", receivedAt = t0))

        sink.stored.single().createdAt shouldBe t0
    }
})
