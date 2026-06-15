package dev.portfolio.syncbridge.schedule

import io.kotest.core.spec.style.StringSpec
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope

class ReentrancyGuardTest : StringSpec({

    "reentrant call is skipped while one runs" {
        coroutineScope {
            val guard = ReentrancyGuard()
            val started = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()
            val first = async {
                guard.runExclusive {
                    started.complete(Unit)
                    release.await()
                    "first"
                }
            }
            started.await()
            guard.runExclusive { "second" } shouldBe null
            release.complete(Unit)
            first.await() shouldBe "first"
        }
    }

    "sequential call runs normally after the previous finished" {
        val guard = ReentrancyGuard()
        guard.runExclusive { "first" } shouldBe "first"
        guard.runExclusive { "second" } shouldBe "second"
    }
})
