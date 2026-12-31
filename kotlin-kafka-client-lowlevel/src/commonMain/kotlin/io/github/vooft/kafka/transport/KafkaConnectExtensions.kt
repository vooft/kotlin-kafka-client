package io.github.vooft.kafka.transport

import io.github.vooft.kafka.transport.common.nextHeader
import io.github.vooft.kafka.transport.dtos.KafkaRequest
import io.github.vooft.kafka.transport.dtos.KafkaResponse
import io.github.vooft.kafka.transport.dtos.KafkaResponseHeader
import io.github.vooft.kafka.transport.serialization.decode
import io.github.vooft.kafka.transport.serialization.encode
import io.github.vooft.kafka.utils.toHexString
import kotlinx.io.Buffer
import kotlinx.io.readByteArray
import kotlinx.serialization.DeserializationStrategy
import kotlinx.serialization.SerializationStrategy
import kotlinx.serialization.serializer

suspend inline fun <reified Rq : KafkaRequest, reified Rs : KafkaResponse> KafkaConnection.sendRequest(request: Rq): Rs =
    sendRequest(request, serializer<Rq>(), serializer<Rs>())

suspend fun <Rq : KafkaRequest, Rs : KafkaResponse> KafkaConnection.sendRequest(
    request: Rq,
    requestSerializer: SerializationStrategy<Rq>,
    responseDeserializer: DeserializationStrategy<Rs>
): Rs {
    val requestHeader = request.nextHeader()
    val requestBuf = Buffer().apply {
        encode(requestHeader)
        encode(requestSerializer, request)
    }

    return exchange(requestBuf.withSize()).run {
        // TODO: use version from the header to determine which one to deserialize
        val responseHeader = decode<KafkaResponseHeader>()
        check(responseHeader.correlationId == requestHeader.correlationId) {
            "Unexpected correlation id: expected ${requestHeader.correlationId}, received ${responseHeader.correlationId}"
        }

        val result = decode(responseDeserializer)

        val remaining = readByteArray()
        require(remaining.isEmpty()) { "Buffer is not empty: ${remaining.toHexString()}" }

        result
    }
}

private fun Buffer.withSize() = Buffer().also {
    it.writeInt(size.toInt())
    it.write(this, size)
}
