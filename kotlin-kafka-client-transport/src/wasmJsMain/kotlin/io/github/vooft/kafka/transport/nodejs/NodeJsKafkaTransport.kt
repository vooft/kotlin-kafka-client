package io.github.vooft.kafka.transport.nodejs

import io.github.oshai.kotlinlogging.KotlinLogging
import io.github.vooft.kafka.transport.KafkaConnection
import io.github.vooft.kafka.transport.KafkaTransport
import io.github.vooft.kafka.transport.SequentialKafkaConnection
import io.github.vooft.kafka.transport.nodejs.internal.Socket
import io.github.vooft.kafka.transport.nodejs.internal.connect
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.io.Source
import kotlinx.io.readByteArray
import org.khronos.webgl.Uint8Array

class NodeJsKafkaTransport : KafkaTransport {

    private val connectionsMutex = Mutex()
    private val connections = mutableListOf<Socket>()

    override suspend fun connect(host: String, port: Int): KafkaConnection {
        val socket = connect(port, host)
        connectionsMutex.withLock { connections.add(socket) }
        return NodeJsKafkaConnection(socket)
    }

    override suspend fun close() {
        for (connection in connections) {
            connection.destroy()
        }
    }
}

private class NodeJsKafkaConnection(private val socket: Socket) : SequentialKafkaConnection() {

    private val accumulator = SocketKafkaMessageAccumulator(socket)

    override val isClosed: Boolean
        get() = socket.readyState != "open" && socket.readyState != "opening"

    override suspend fun writeMessage(source: Source) {
        // returned value only signals backpressure, data is buffered by the socket and will be sent anyway
        socket.write(Uint8Array(source.readByteArray().toJsArray()))
    }

    override suspend fun readMessage(): Source = accumulator.receive()

    override suspend fun close() {
        socket.destroy()
    }

    companion object {
        private val logger = KotlinLogging.logger { }
    }
}

private fun ByteArray.toJsArray(): JsArray<JsNumber> {
    val result = JsArray<JsNumber>()
    forEachIndexed { index, byte -> result[index] = byte.toInt().toJsNumber() }
    return result
}
