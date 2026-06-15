package dev.portfolio.syncbridge.schedule

import java.time.Instant

fun interface Clock {
    fun now(): Instant
}
