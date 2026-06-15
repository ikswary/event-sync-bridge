package dev.portfolio.syncbridge.process

import dev.portfolio.syncbridge.model.ActionResult
import dev.portfolio.syncbridge.model.SyncStatus
import dev.portfolio.syncbridge.model.Transition
import dev.portfolio.syncbridge.support.CountingProcessor
import dev.portfolio.syncbridge.support.contendProc
import dev.portfolio.syncbridge.support.failProc
import dev.portfolio.syncbridge.support.failedAction
import dev.portfolio.syncbridge.support.pending
import dev.portfolio.syncbridge.support.proc
import dev.portfolio.syncbridge.support.processing
import dev.portfolio.syncbridge.support.succeedProc
import dev.portfolio.syncbridge.support.succeeded
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.StringSpec
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain
import io.kotest.matchers.types.shouldBeInstanceOf
import kotlin.coroutines.cancellation.CancellationException

class ActionDispatcherTest : StringSpec({

    "idempotent: already-succeeded action is not re-invoked" {
        val counting = CountingProcessor("a")
        val req = processing(actions = listOf(succeeded("a"), pending("b")))
        ActionDispatcher(listOf(counting, succeedProc("b"))).dispatch(req)
        counting.calls shouldBe 0
    }

    "all actions succeed -> Completed" {
        val req = processing(actions = listOf(pending("a"), pending("b")))
        val t = ActionDispatcher(listOf(succeedProc("a"), succeedProc("b"))).dispatch(req)
        t.shouldBeInstanceOf<Transition.Completed>()
        t.next.status shouldBe SyncStatus.COMPLETED
    }

    "supports() routing picks the matching processor, not a foreign one" {
        val req = processing(actions = listOf(pending("b")))
        val t = ActionDispatcher(listOf(failProc("a"), succeedProc("b"))).dispatch(req)
        t.shouldBeInstanceOf<Transition.Completed>()
    }

    "contended downstream refunds tryCount (race is not failure)" {
        val entered = processing(tryCount = 3, actions = listOf(pending("x")))
        val t = ActionDispatcher(listOf(contendProc("x"))).dispatch(entered)
        t.shouldBeInstanceOf<Transition.Rescheduled>()
        t.next.tryCount shouldBe 2
        t.next.status shouldBe SyncStatus.WAITING
    }

    "failure under limit retries" {
        val t = ActionDispatcher(listOf(failProc("x")))
            .dispatch(processing(tryCount = 2, actions = listOf(pending("x"))))
        t.shouldBeInstanceOf<Transition.Retried>()
        t.next.tryCount shouldBe 2
        t.next.status shouldBe SyncStatus.WAITING
    }

    "failure at limit errors" {
        val t = ActionDispatcher(listOf(failProc("x")))
            .dispatch(processing(tryCount = 3, actions = listOf(pending("x"))))
        t.shouldBeInstanceOf<Transition.ErrorOccurred>()
        t.next.tryCount shouldBe 3
        t.next.status shouldBe SyncStatus.ERROR
    }

    "failure preserves the cause trace on the action" {
        val t = ActionDispatcher(listOf(failProc("x", IllegalStateException("downstream 5xx"))))
            .dispatch(processing(tryCount = 2, actions = listOf(pending("x"))))
        val action = t.next.actions.first { it.actionType == "x" }
        action.result shouldBe ActionResult.FAILED
        action.failureTrace.shouldBeInstanceOf<String>()
        action.failureTrace!! shouldContain "IllegalStateException"
        action.failureTrace!! shouldContain "downstream 5xx"
    }

    "multi-action partial: one succeeds, one contends -> Rescheduled, success preserved" {
        val req = processing(tryCount = 2, actions = listOf(pending("a"), pending("b")))
        val t = ActionDispatcher(listOf(succeedProc("a"), contendProc("b"))).dispatch(req)
        t.shouldBeInstanceOf<Transition.Rescheduled>()
        t.next.tryCount shouldBe 1
        t.next.actions.first { it.actionType == "a" }.result shouldBe ActionResult.SUCCEEDED
        t.next.actions.first { it.actionType == "b" }.result shouldBe ActionResult.PENDING
    }

    "multi-action partial: one succeeds, one fails under limit -> Retried, success preserved" {
        val req = processing(tryCount = 1, actions = listOf(pending("a"), pending("b")))
        val t = ActionDispatcher(listOf(succeedProc("a"), failProc("b"))).dispatch(req)
        t.shouldBeInstanceOf<Transition.Retried>()
        t.next.actions.first { it.actionType == "a" }.result shouldBe ActionResult.SUCCEEDED
        t.next.actions.first { it.actionType == "b" }.result shouldBe ActionResult.FAILED
    }

    "mixed failure + contention under limit retries WITHOUT refunding tryCount (failure is a real try)" {
        val req = processing(tryCount = 2, actions = listOf(pending("a"), pending("b")))
        val t = ActionDispatcher(listOf(failProc("a"), contendProc("b"))).dispatch(req)
        t.shouldBeInstanceOf<Transition.Retried>()
        t.next.tryCount shouldBe 2
        t.next.actions.first { it.actionType == "a" }.result shouldBe ActionResult.FAILED
        t.next.actions.first { it.actionType == "b" }.result shouldBe ActionResult.PENDING
    }

    "mixed failure + contention at limit errors (failure dominates contention)" {
        val req = processing(tryCount = 3, actions = listOf(pending("a"), pending("b")))
        val t = ActionDispatcher(listOf(failProc("a"), contendProc("b"))).dispatch(req)
        t.shouldBeInstanceOf<Transition.ErrorOccurred>()
        t.next.status shouldBe SyncStatus.ERROR
    }

    "retry success clears a stale failureTrace" {
        val t = ActionDispatcher(listOf(succeedProc("x")))
            .dispatch(processing(tryCount = 2, actions = listOf(failedAction("x", "old stack"))))
        val a = t.next.actions.first { it.actionType == "x" }
        a.result shouldBe ActionResult.SUCCEEDED
        a.failureTrace shouldBe null
    }

    "contention leaves a prior failureTrace untouched (no new failure this round -> refund)" {
        val req = processing(tryCount = 2, actions = listOf(failedAction("x", "old stack")))
        val t = ActionDispatcher(listOf(contendProc("x"))).dispatch(req)
        t.shouldBeInstanceOf<Transition.Rescheduled>()
        t.next.tryCount shouldBe 1
        val a = t.next.actions.first { it.actionType == "x" }
        a.result shouldBe ActionResult.FAILED
        a.failureTrace shouldBe "old stack"
    }

    "no processor for action type throws IllegalArgumentException" {
        shouldThrow<IllegalArgumentException> {
            ActionDispatcher(listOf(succeedProc("a")))
                .dispatch(processing(actions = listOf(pending("z"))))
        }
    }

    "duplicate supports: first processor in list wins" {
        val first = CountingProcessor("x")
        val t = ActionDispatcher(listOf(first, failProc("x")))
            .dispatch(processing(actions = listOf(pending("x"))))
        t.shouldBeInstanceOf<Transition.Completed>()
        first.calls shouldBe 1
    }

    "process re-throws CancellationException instead of swallowing it as Failed" {
        val cancelling = proc("x") { throw CancellationException("cancelled") }
        shouldThrow<CancellationException> { cancelling.process(processing(), "x") }
    }
})
