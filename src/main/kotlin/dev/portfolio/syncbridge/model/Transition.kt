package dev.portfolio.syncbridge.model

sealed interface Transition {
    val next: SyncRequest

    data class Requeued(override val next: SyncRequest) : Transition

    data class Rescheduled(override val next: SyncRequest) : Transition

    data class Retried(override val next: SyncRequest) : Transition

    data class Completed(override val next: SyncRequest) : Transition

    data class ErrorOccurred(override val next: SyncRequest) : Transition
}
