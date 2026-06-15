package dev.portfolio.syncbridge.process

import dev.portfolio.syncbridge.model.SyncRequest
import dev.portfolio.syncbridge.support.processing
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.StringSpec
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlin.coroutines.cancellation.CancellationException

class ConcurrencyLimiterTest : StringSpec({

    "max must be >= 1" {
        shouldThrow<IllegalArgumentException> { ConcurrencyLimiter(0) }
    }

    "within the limit, all slots are granted" {
        val limiter = ConcurrencyLimiter(2)
        coroutineScope {
            val release = CompletableDeferred<Unit>()
            val in1 = CompletableDeferred<Unit>()
            val in2 = CompletableDeferred<Unit>()
            launch { limiter.withSlotOrContend { in1.complete(Unit); release.await() } }
            launch { limiter.withSlotOrContend { in2.complete(Unit); release.await() } }
            in1.await(); in2.await()
            release.complete(Unit)
        }
    }

    "the (N+1)th concurrent entrant is rejected — reject, not block" {
        val limiter = ConcurrencyLimiter(2)
        coroutineScope {
            val release = CompletableDeferred<Unit>()
            val in1 = CompletableDeferred<Unit>()
            val in2 = CompletableDeferred<Unit>()
            launch { limiter.withSlotOrContend { in1.complete(Unit); release.await() } }
            launch { limiter.withSlotOrContend { in2.complete(Unit); release.await() } }
            in1.await(); in2.await()
            shouldThrow<ContentionException> { limiter.withSlotOrContend { } }
            release.complete(Unit)
        }
    }

    "a released slot can be re-acquired" {
        val limiter = ConcurrencyLimiter(1)
        limiter.withSlotOrContend { }
        limiter.withSlotOrContend { 42 } shouldBe 42
    }

    "cancellation propagates (not masqueraded as contention) and the slot is released" {
        val limiter = ConcurrencyLimiter(1)
        shouldThrow<CancellationException> {
            limiter.withSlotOrContend { throw CancellationException("cancelled") }
        }
        limiter.withSlotOrContend { 7 } shouldBe 7
    }

    "a saturated limiter makes a processor yield LockContended through process()" {
        val limiter = ConcurrencyLimiter(1)
        val inside = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val holder = object : SyncActionProcessor() {
            override fun supports(actionType: String) = actionType == "x"
            override suspend fun handle(req: SyncRequest, actionType: String) {
                limiter.withSlotOrContend { inside.complete(Unit); release.await() }
            }
        }
        val contender = object : SyncActionProcessor() {
            override fun supports(actionType: String) = actionType == "x"
            override suspend fun handle(req: SyncRequest, actionType: String) {
                limiter.withSlotOrContend { }
            }
        }
        coroutineScope {
            launch { holder.process(processing(), "x") }
            inside.await()
            contender.process(processing(), "x") shouldBe ActionOutcome.LockContended
            release.complete(Unit)
        }
    }

    "declared limiter on processor blocks second concurrent process() without manual call in handle()" {
        val inside = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val processor = object : SyncActionProcessor() {
            override val concurrencyLimiter = ConcurrencyLimiter(1)
            override fun supports(actionType: String) = actionType == "x"
            override suspend fun handle(req: SyncRequest, actionType: String) {
                inside.complete(Unit)
                release.await()
            }
        }
        coroutineScope {
            launch { processor.process(processing(), "x") }
            inside.await()
            processor.process(processing(id = 2), "x") shouldBe ActionOutcome.LockContended
            release.complete(Unit)
        }
    }

    "declared limiter slot is released after first process() completes — next succeeds" {
        val processor = object : SyncActionProcessor() {
            override val concurrencyLimiter = ConcurrencyLimiter(1)
            override fun supports(actionType: String) = actionType == "x"
            override suspend fun handle(req: SyncRequest, actionType: String) {}
        }
        processor.process(processing(), "x") shouldBe ActionOutcome.Succeeded
        processor.process(processing(id = 2), "x") shouldBe ActionOutcome.Succeeded
    }

    "null limiter (default) allows unlimited concurrent process() calls" {
        val processor = object : SyncActionProcessor() {
            override fun supports(actionType: String) = actionType == "x"
            override suspend fun handle(req: SyncRequest, actionType: String) {}
        }
        coroutineScope {
            val deferred = (1..5).map { id ->
                async { processor.process(processing(id = id.toLong()), "x") }
            }
            val results = deferred.map { it.await() }
            results.all { it == ActionOutcome.Succeeded } shouldBe true
        }
    }
})
