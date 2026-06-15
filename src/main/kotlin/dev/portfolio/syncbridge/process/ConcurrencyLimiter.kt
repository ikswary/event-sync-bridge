package dev.portfolio.syncbridge.process

import java.util.concurrent.atomic.AtomicInteger

class ConcurrencyLimiter(private val max: Int) {
    init {
        require(max >= 1) { "max must be >= 1, got $max" }
    }

    private val inFlight = AtomicInteger(0)

    suspend fun <T> withSlotOrContend(block: suspend () -> T): T {
        if (inFlight.incrementAndGet() > max) {
            inFlight.decrementAndGet()
            throw ContentionException("concurrency limit $max reached")
        }
        try {
            return block()
        } finally {
            inFlight.decrementAndGet()
        }
    }
}
