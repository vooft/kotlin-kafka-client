package io.github.vooft.kafka.cluster

import kotlinx.coroutines.delay
import kotlin.time.Duration.Companion.milliseconds

internal val RETRY_BACKOFF = 100.milliseconds
internal const val MAX_ATTEMPTS = 300

/**
 * Calls [block] until it returns a non-null value, waiting for [RETRY_BACKOFF] in between.
 */
internal suspend fun <T : Any> retryWithBackoff(description: String, block: suspend () -> T?): T {
    repeat(MAX_ATTEMPTS) {
        block()?.let { return it }
        delay(RETRY_BACKOFF)
    }

    error("$description did not succeed after $MAX_ATTEMPTS attempts")
}
