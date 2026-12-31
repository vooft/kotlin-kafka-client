package io.github.vooft.kafka.transport.nodejs

import io.github.oshai.kotlinlogging.KotlinLogging
import io.github.vooft.kafka.transport.nodejs.internal.Socket
import io.github.vooft.kafka.transport.nodejs.internal.on
import kotlinx.coroutines.channels.Channel
import kotlinx.io.Buffer
import kotlinx.io.IOException
import kotlinx.io.readByteArray
import org.khronos.webgl.Uint8Array
import org.khronos.webgl.get

internal class SocketKafkaMessageAccumulator(socket: Socket) {
    private val messageBufferChannel = Channel<Buffer>(Channel.UNLIMITED)

    private var currentLength = -1
    private var currentBuffer = Buffer()

    init {
        socket.on(
            onData = { consume(it) },
            onError = { logger.error(it.get()) { "NodeJS socket error" } },
            onClose = {
                logger.trace { "NodeJS socket closed" }
                // otherwise pending receive() would never complete
                messageBufferChannel.close(IOException("Socket is closed"))
            }
        )
    }

    suspend fun receive(): Buffer = messageBufferChannel.receive()

    private fun consume(frame: Uint8Array) {
        logger.trace { "received frame: ${frame.length}" }
        currentBuffer.write(ByteArray(frame.length) { frame[it] })
        updateCurrentLength()

        // single frame can contain several messages
        while (currentLength != -1 && currentBuffer.size >= currentLength) {
            val message = Buffer()
            message.write(currentBuffer.readByteArray(currentLength))
            messageBufferChannel.trySend(message)

            currentLength = -1
            updateCurrentLength()
        }
    }

    private fun updateCurrentLength() {
        if (currentLength == -1 && currentBuffer.size >= 4) {
            currentLength = currentBuffer.readInt()
        }
    }

    companion object {
        private val logger = KotlinLogging.logger { }
    }
}
