package dev.portfolio.syncbridge.process

import dev.portfolio.syncbridge.model.ActionResult
import dev.portfolio.syncbridge.model.SyncAction
import dev.portfolio.syncbridge.model.SyncRequest
import dev.portfolio.syncbridge.model.SyncStatus
import dev.portfolio.syncbridge.model.Transition

class ActionDispatcher(
    private val processors: List<SyncActionProcessor>,
    private val maxTry: Int = 3,
) {
    suspend fun dispatch(req: SyncRequest): Transition {
        val pending = req.actions.filter { it.result != ActionResult.SUCCEEDED }
        var updated = req.actions
        var contended = false
        var failed = false
        for (a in pending) {
            when (val outcome = processorFor(a.actionType).process(req, a.actionType)) {
                ActionOutcome.Succeeded -> updated = mark(updated, a.actionType, ActionResult.SUCCEEDED, null)
                is ActionOutcome.Failed -> {
                    updated = mark(updated, a.actionType, ActionResult.FAILED, outcome.cause.stackTraceToString())
                    failed = true
                }
                ActionOutcome.LockContended -> contended = true
            }
        }
        val withActions = req.copy(actions = updated)
        return when {
            updated.all { it.result == ActionResult.SUCCEEDED } ->
                Transition.Completed(withActions.copy(status = SyncStatus.COMPLETED))
            failed && req.tryCount >= maxTry ->
                Transition.ErrorOccurred(withActions.copy(status = SyncStatus.ERROR))
            failed ->
                Transition.Retried(withActions.copy(status = SyncStatus.WAITING))
            contended ->
                Transition.Rescheduled(
                    withActions.copy(status = SyncStatus.WAITING, tryCount = req.tryCount - 1),
                )
            else ->
                Transition.Retried(withActions.copy(status = SyncStatus.WAITING))
        }
    }

    private fun processorFor(actionType: String): SyncActionProcessor =
        processors.firstOrNull { it.supports(actionType) }
            ?: throw IllegalArgumentException("no processor supports action type: $actionType")

    private fun mark(
        actions: List<SyncAction>,
        type: String,
        result: ActionResult,
        failureTrace: String?,
    ): List<SyncAction> =
        actions.map { if (it.actionType == type) it.copy(result = result, failureTrace = failureTrace) else it }
}
