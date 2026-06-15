package dev.portfolio.syncbridge.process

import dev.portfolio.syncbridge.model.SyncRequest
import kotlin.coroutines.cancellation.CancellationException

abstract class SyncActionProcessor {
    abstract fun supports(actionType: String): Boolean

    protected open val concurrencyLimiter: ConcurrencyLimiter? = null

    protected abstract suspend fun handle(req: SyncRequest, actionType: String)

    suspend fun process(req: SyncRequest, actionType: String): ActionOutcome {
        val limiter = concurrencyLimiter
        return runCatching {
            if (limiter == null) handle(req, actionType)
            else limiter.withSlotOrContend { handle(req, actionType) }
        }.fold(
            onSuccess = { ActionOutcome.Succeeded },
            onFailure = { e ->
                if (e is CancellationException) throw e
                if (e is ContentionException) ActionOutcome.LockContended else ActionOutcome.Failed(e)
            },
        )
    }
}
