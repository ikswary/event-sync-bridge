package dev.portfolio.syncbridge.support

import dev.portfolio.syncbridge.schedule.Clock
import java.time.Instant

class MutableClock(var instant: Instant) : Clock {
    override fun now(): Instant = instant
}
