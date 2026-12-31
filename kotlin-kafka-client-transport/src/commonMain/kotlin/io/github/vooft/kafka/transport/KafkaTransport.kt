package io.github.vooft.kafka.transport

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.io.Source

interface KafkaTransport {
    suspend fun connect(host: String, port: Int): KafkaConnection
    suspend fun close()

    companion object
}

expect fun KafkaTransport.Companion.createDefault(coroutineScope: CoroutineScope): KafkaTransport

interface KafkaConnection {

    val isClosed: Boolean

    /**
     * Sends a request and waits for the response to it.
     *
     * Safe to call concurrently, requests are executed one by one.
     */
    suspend fun exchange(request: Source): Source

    suspend fun close()
}

/**
 * Kafka responds to the requests in the order they were sent, so a request and its response must be handled as a single unit,
 * otherwise concurrent callers can receive each other's responses.
 */
internal abstract class SequentialKafkaConnection : KafkaConnection {

    private val exchangeMutex = Mutex()

    protected abstract suspend fun writeMessage(source: Source)
    protected abstract suspend fun readMessage(): Source

    override suspend fun exchange(request: Source): Source = exchangeMutex.withLock {
        require(!isClosed) { "Socket is closed" }

        var completed = false
        try {
            writeMessage(request)
            readMessage().also { completed = true }
        } finally {
            // response might still arrive later and would be treated as a response to the next request
            if (!completed) {
                close()
            }
        }
    }
}
