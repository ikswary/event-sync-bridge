package dev.portfolio.syncbridge.schedule

import dev.portfolio.syncbridge.model.SyncStatus
import dev.portfolio.syncbridge.model.Transition
import dev.portfolio.syncbridge.process.ActionDispatcher
import dev.portfolio.syncbridge.select.SyncRepository
import dev.portfolio.syncbridge.select.SyncSelector

class SyncScheduler(
    private val repo: SyncRepository,
    private val selector: SyncSelector,
    private val dispatcher: ActionDispatcher,
    private val clock: Clock,
    private val policy: SyncPolicy = SyncPolicy(),
    private val guard: ReentrancyGuard = ReentrancyGuard(),
) {
    suspend fun poll(): List<Transition>? = guard.runExclusive { tick() }

    suspend fun tick(): List<Transition> {
        val chunk = repo.lockChunk(policy.chunkLimit, clock.now(), policy.timeout)
        return selector.pickGroupHeads(chunk).mapNotNull { head ->
            when (head.status) {
                SyncStatus.PROCESSING ->
                    if (clock.now().isAfter(head.scheduledDate.plus(policy.timeout))) {
                        Transition.Requeued(
                            head.copy(status = SyncStatus.WAITING, scheduledDate = clock.now()),
                        )
                    } else {
                        null
                    }
                SyncStatus.WAITING ->
                    if (!selector.isGlobalHead(head)) {
                        Transition.Requeued(head.copy(scheduledDate = clock.now()))
                    } else {
                        dispatcher.dispatch(
                            head.copy(status = SyncStatus.PROCESSING, tryCount = head.tryCount + 1),
                        )
                    }
                else -> null
            }
        }
    }
}
