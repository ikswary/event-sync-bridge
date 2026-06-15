package dev.portfolio.syncbridge.select

import dev.portfolio.syncbridge.model.SyncRequest

class SyncSelector(private val repo: SyncRepository) {

    fun pickGroupHeads(chunk: List<SyncRequest>): List<SyncRequest> =
        chunk.groupBy { it.type to it.key }
            .values.mapNotNull { group ->
                group.minWithOrNull(compareBy({ it.createdAt }, { it.id }))
            }

    suspend fun isGlobalHead(req: SyncRequest): Boolean {
        val siblings = repo.siblings(req.type, req.key)
        if (siblings.isEmpty()) return true
        val first = siblings.minWithOrNull(compareBy({ it.createdAt }, { it.id }))
        return first?.id == req.id
    }
}
