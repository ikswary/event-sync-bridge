package dev.portfolio.syncbridge.ingress

import dev.portfolio.syncbridge.model.SyncAction
import dev.portfolio.syncbridge.model.SyncRequest
import dev.portfolio.syncbridge.support.InMemoryInboundSink
import dev.portfolio.syncbridge.support.t0
import io.kotest.core.spec.style.StringSpec
import io.kotest.matchers.shouldBe

class IdempotentReceiverTest : StringSpec({

    fun req(externalId: String, id: Long = 1): SyncRequest = SyncRequest(
        id = id,
        type = "A",
        key = "k",
        createdAt = t0,
        actions = listOf(SyncAction("x")),
        externalId = externalId,
        source = InboundSource.EVENT,
    )

    "same externalId admitted twice -> stored once, second admit is false" {
        val sink = InMemoryInboundSink()
        val receiver = IdempotentReceiver(sink)

        receiver.admit(req("dup", id = 1)) shouldBe true
        receiver.admit(req("dup", id = 2)) shouldBe false

        sink.stored.size shouldBe 1
        sink.stored.single().id shouldBe 1
    }

    "distinct externalIds are each admitted" {
        val sink = InMemoryInboundSink()
        val receiver = IdempotentReceiver(sink)

        receiver.admit(req("a", id = 1)) shouldBe true
        receiver.admit(req("b", id = 2)) shouldBe true

        sink.stored.size shouldBe 2
    }
})
