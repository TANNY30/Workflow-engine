package com.chronos.engine

import com.chronos.model.RetryPolicy
import kotlin.math.min
import kotlin.math.pow
import kotlin.random.Random

/**
 * Computes exponential backoff with optional bounded jitter for failed activity retries.
 */
object RetryCalculator {
    fun shouldRetry(attempt: Int, errorType: String, policy: RetryPolicy): Boolean {
        if (attempt >= policy.maxAttempts) return false
        if (policy.nonRetryableErrorTypes.any { it.equals(errorType, ignoreCase = true) }) return false
        return true
    }

    fun nextBackoffMs(attempt: Int, policy: RetryPolicy, jitterRatio: Double = 0.1, random: Random = Random.Default): Long {
        val safeAttempt = attempt.coerceAtLeast(1)
        val raw = policy.initialIntervalMs.toDouble() * policy.backoffCoefficient.pow((safeAttempt - 1).toDouble())
        val capped = min(raw, policy.maxIntervalMs.toDouble()).toLong().coerceAtLeast(10L)
        if (jitterRatio <= 0.0) return capped
        val jitterWindow = (capped * jitterRatio).toLong().coerceAtLeast(1L)
        val offset = random.nextLong(-jitterWindow, jitterWindow + 1)
        return (capped + offset).coerceIn(10L, policy.maxIntervalMs.coerceAtLeast(10L))
    }
}
