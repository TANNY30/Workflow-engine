package com.chronos.engine

import java.nio.ByteBuffer
import java.security.MessageDigest
import kotlin.math.abs

/**
 * Deterministic consistent shard router mapping any workflowId to a fixed shard in [0, numShards).
 * Ensures all history events, task queue items, and timers for a workflow co-locate to the same shard.
 */
class ShardRouter(val numShards: Int) {
    init {
        require(numShards > 0) { "numShards must be positive" }
    }

    fun shardFor(namespace: String, workflowId: String): Int {
        val digest = MessageDigest.getInstance("SHA-256")
            .digest("$namespace:$workflowId".toByteArray(Charsets.UTF_8))
        val intVal = ByteBuffer.wrap(digest, 0, 4).int
        return abs(intVal.toLong() % numShards).toInt()
    }
}
