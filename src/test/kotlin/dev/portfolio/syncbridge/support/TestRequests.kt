package dev.portfolio.syncbridge.support

import dev.portfolio.syncbridge.model.ActionResult
import dev.portfolio.syncbridge.model.SyncAction
import dev.portfolio.syncbridge.model.SyncRequest
import dev.portfolio.syncbridge.model.SyncStatus
import dev.portfolio.syncbridge.process.ContentionException
import dev.portfolio.syncbridge.process.SyncActionProcessor
import java.time.Instant

val t0: Instant = Instant.parse("2026-01-01T00:00:00Z")

fun pending(actionType: String): SyncAction = SyncAction(actionType, ActionResult.PENDING)

fun succeeded(actionType: String): SyncAction = SyncAction(actionType, ActionResult.SUCCEEDED)

fun failedAction(actionType: String, trace: String = "old failure"): SyncAction =
    SyncAction(actionType, ActionResult.FAILED, trace)

fun waiting(
    id: Long,
    type: String = "A",
    key: String = "k",
    createdAt: Instant = t0,
    tryCount: Int = 0,
    scheduledDate: Instant = createdAt,
    actions: List<SyncAction> = listOf(pending("x")),
): SyncRequest = SyncRequest(
    id = id,
    type = type,
    key = key,
    createdAt = createdAt,
    status = SyncStatus.WAITING,
    tryCount = tryCount,
    scheduledDate = scheduledDate,
    actions = actions,
)

fun processing(
    id: Long = 1,
    type: String = "A",
    key: String = "k",
    createdAt: Instant = t0,
    tryCount: Int = 1,
    scheduledDate: Instant = createdAt,
    actions: List<SyncAction> = listOf(pending("x")),
): SyncRequest = SyncRequest(
    id = id,
    type = type,
    key = key,
    createdAt = createdAt,
    status = SyncStatus.PROCESSING,
    tryCount = tryCount,
    scheduledDate = scheduledDate,
    actions = actions,
)

fun proc(type: String, behavior: suspend () -> Unit = {}): SyncActionProcessor =
    object : SyncActionProcessor() {
        override fun supports(actionType: String): Boolean = actionType == type
        override suspend fun handle(req: SyncRequest, actionType: String) = behavior()
    }

fun succeedProc(type: String): SyncActionProcessor = proc(type)

fun failProc(type: String, cause: Throwable = RuntimeException("boom")): SyncActionProcessor =
    proc(type) { throw cause }

fun contendProc(type: String): SyncActionProcessor = proc(type) { throw ContentionException() }

class CountingProcessor(private val type: String = "a") : SyncActionProcessor() {
    var calls = 0
    override fun supports(actionType: String): Boolean = actionType == type
    override suspend fun handle(req: SyncRequest, actionType: String) {
        calls++
    }
}
