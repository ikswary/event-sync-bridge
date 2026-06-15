package dev.portfolio.syncbridge.process

sealed interface ActionOutcome {
    object Succeeded : ActionOutcome

    data class Failed(val cause: Throwable) : ActionOutcome

    object LockContended : ActionOutcome
}
