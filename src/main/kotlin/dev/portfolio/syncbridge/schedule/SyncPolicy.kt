package dev.portfolio.syncbridge.schedule

import java.time.Duration

data class SyncPolicy(
    val maxTry: Int = 3,
    val timeout: Duration = Duration.ofHours(1),
    val chunkLimit: Int = 20,
)
