package dev.portfolio.syncbridge.schedule

import dev.portfolio.syncbridge.model.Transition
import dev.portfolio.syncbridge.process.ActionDispatcher
import dev.portfolio.syncbridge.select.SyncSelector
import dev.portfolio.syncbridge.support.InMemorySyncRepository
import dev.portfolio.syncbridge.support.MutableClock
import dev.portfolio.syncbridge.support.pending
import dev.portfolio.syncbridge.support.processing
import dev.portfolio.syncbridge.support.succeedProc
import dev.portfolio.syncbridge.support.t0
import dev.portfolio.syncbridge.support.waiting
import io.kotest.core.spec.style.StringSpec
import io.kotest.matchers.collections.shouldBeEmpty
import io.kotest.matchers.collections.shouldHaveSize
import io.kotest.matchers.shouldBe
import io.kotest.matchers.shouldNotBe
import io.kotest.matchers.types.shouldBeInstanceOf
import java.time.Duration

class SyncSchedulerTest : StringSpec({

    val succeed = succeedProc("x")

    fun scheduler(repo: InMemorySyncRepository, clock: MutableClock) =
        SyncScheduler(repo, SyncSelector(repo), ActionDispatcher(listOf(succeed)), clock)

    "single waiting head with no rival completes end-to-end" {
        val clock = MutableClock(t0)
        val req = waiting(id = 1, actions = listOf(pending("x")))
        val repo = InMemorySyncRepository(mutableListOf(req))
        val transitions = scheduler(repo, clock).tick()
        transitions shouldHaveSize 1
        transitions.single().shouldBeInstanceOf<Transition.Completed>()
    }

    "poll returns tick result when not contended" {
        val clock = MutableClock(t0)
        val req = waiting(id = 1, actions = listOf(pending("x")))
        val repo = InMemorySyncRepository(mutableListOf(req))
        val transitions = scheduler(repo, clock).poll()
        transitions shouldNotBe null
        transitions!! shouldHaveSize 1
        transitions.single().shouldBeInstanceOf<Transition.Completed>()
    }

    "second-gate loser is requeued with scheduledDate advanced to now" {
        val now = t0.plus(Duration.ofMinutes(5))
        val clock = MutableClock(now)
        val older = waiting(id = 1, type = "A", key = "k", createdAt = t0)
        val newer = waiting(
            id = 2,
            type = "A",
            key = "k",
            createdAt = t0.plusSeconds(10),
            scheduledDate = t0.minusSeconds(60),
        )
        val olderFuture = older.copy(scheduledDate = now.plus(Duration.ofHours(1)))
        val repo = InMemorySyncRepository(mutableListOf(olderFuture, newer))
        val t = scheduler(repo, clock).tick().single()
        t.shouldBeInstanceOf<Transition.Requeued>()
        t.next.id shouldBe 2L
        t.next.scheduledDate shouldBe now
    }

    "timed-out PROCESSING is requeued, not errored" {
        val clock = MutableClock(t0)
        val zombie = processing(id = 1, scheduledDate = t0, actions = listOf(pending("x")))
        val repo = InMemorySyncRepository(mutableListOf(zombie))
        clock.instant = t0.plus(Duration.ofHours(2))
        scheduler(repo, clock).tick().single().shouldBeInstanceOf<Transition.Requeued>()
    }

    "PROCESSING within timeout is not picked up" {
        val clock = MutableClock(t0.plus(Duration.ofMinutes(30)))
        val fresh = processing(id = 1, scheduledDate = t0, actions = listOf(pending("x")))
        val repo = InMemorySyncRepository(mutableListOf(fresh))
        scheduler(repo, clock).tick().shouldBeEmpty()
    }
})
