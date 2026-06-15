package dev.portfolio.syncbridge.schedule

import java.util.concurrent.atomic.AtomicBoolean

class ReentrancyGuard {
    private val running = AtomicBoolean(false)

    suspend fun <T> runExclusive(block: suspend () -> T): T? {
        if (!running.compareAndSet(false, true)) return null
        return try {
            block()
        } finally {
            running.set(false)
        }
    }
}
