package dev.portfolio.syncbridge.select

import dev.portfolio.syncbridge.support.InMemorySyncRepository
import dev.portfolio.syncbridge.support.t0
import dev.portfolio.syncbridge.support.waiting
import io.kotest.core.spec.style.StringSpec
import io.kotest.matchers.collections.shouldContainExactlyInAnyOrder
import io.kotest.matchers.shouldBe

class SyncSelectorTest : StringSpec({

    fun selector(vararg reqs: dev.portfolio.syncbridge.model.SyncRequest) =
        SyncSelector(InMemorySyncRepository(reqs.toMutableList()))

    "first gate: same (type,key) collapses to the oldest head" {
        val a = waiting(id = 1, type = "A", key = "k", createdAt = t0.plusSeconds(20))
        val b = waiting(id = 2, type = "A", key = "k", createdAt = t0)
        val c = waiting(id = 3, type = "A", key = "k", createdAt = t0.plusSeconds(10))
        val heads = selector(a, b, c).pickGroupHeads(listOf(a, b, c))
        heads.map { it.id } shouldBe listOf(2L)
    }

    "first gate: equal createdAt breaks tie by smaller id deterministically" {
        val one = waiting(id = 1, type = "A", key = "k", createdAt = t0)
        val two = waiting(id = 2, type = "A", key = "k", createdAt = t0)
        val repo = InMemorySyncRepository(mutableListOf(one, two))
        val sel = SyncSelector(repo)
        sel.pickGroupHeads(listOf(two, one)).map { it.id } shouldBe listOf(1L)
        sel.isGlobalHead(one) shouldBe true
        sel.isGlobalHead(two) shouldBe false
    }

    "first gate: different keys run in parallel" {
        val k1 = waiting(id = 1, type = "A", key = "k1", createdAt = t0)
        val k2 = waiting(id = 2, type = "A", key = "k2", createdAt = t0)
        val heads = selector(k1, k2).pickGroupHeads(listOf(k1, k2))
        heads.map { it.id } shouldContainExactlyInAnyOrder listOf(1L, 2L)
    }

    "first gate: type is part of the group key" {
        val a = waiting(id = 1, type = "A", key = "k", createdAt = t0)
        val b = waiting(id = 2, type = "B", key = "k", createdAt = t0)
        val heads = selector(a, b).pickGroupHeads(listOf(a, b))
        heads.map { it.id } shouldContainExactlyInAnyOrder listOf(1L, 2L)
    }

    "second gate rejects when an older global sibling exists" {
        val older = waiting(id = 1, type = "A", key = "k", createdAt = t0)
        val newer = waiting(id = 2, type = "A", key = "k", createdAt = t0.plusSeconds(10))
        val repo = InMemorySyncRepository(mutableListOf(older, newer))
        SyncSelector(repo).isGlobalHead(newer) shouldBe false
        SyncSelector(repo).isGlobalHead(older) shouldBe true
    }

    "second gate passes when the only sibling is itself" {
        val self = waiting(id = 1, type = "A", key = "k", createdAt = t0)
        val repo = InMemorySyncRepository(mutableListOf(self))
        SyncSelector(repo).isGlobalHead(self) shouldBe true
    }

    "second gate passes when there are no siblings (compat)" {
        val orphan = waiting(id = 1, type = "A", key = "k", createdAt = t0)
        val repo = InMemorySyncRepository(mutableListOf())
        SyncSelector(repo).isGlobalHead(orphan) shouldBe true
    }
})
