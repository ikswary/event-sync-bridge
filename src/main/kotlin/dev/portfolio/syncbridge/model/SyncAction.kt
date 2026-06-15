package dev.portfolio.syncbridge.model

data class SyncAction(
    val actionType: String,
    val result: ActionResult = ActionResult.PENDING,
    val failureTrace: String? = null,
)
