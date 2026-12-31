package io.github.vooft.kafka.test

import io.github.vooft.kafka.KafkaDockerComposeConfig
import io.github.vooft.kafka.cluster.KafkaCluster
import io.github.vooft.kafka.common.types.KafkaTopic
import io.github.vooft.kafka.producer.send
import io.github.vooft.kafka.transport.common.ErrorCode
import io.kotest.matchers.shouldBe
import kotlinx.io.readString
import runIntegrationTest
import kotlin.test.Test
import kotlin.uuid.Uuid

class KafkaSimpleTest {

    private val totalRecords = 100
    private val topic = KafkaTopic(Uuid.random().toString())
    private val values = List(totalRecords) { it.toString() }

    @Test
    fun should_produce_and_consume_message() = runIntegrationTest {
        val cluster = KafkaCluster(KafkaDockerComposeConfig.bootstrapServers)
        try {
            println("creating producer")
            val producer = cluster.createProducer(topic)

            println("sending values")
            values.forEach {
                producer.send(it, it).errorCode shouldBe ErrorCode.NO_ERROR
                println("Sent $it")
            }

            val consumer = cluster.createConsumer(topic)

            val remaining = values.toMutableList()
            while (remaining.isNotEmpty()) {
                val batch = consumer.consume()
                for (record in batch) {
                    val value = record.value.readString()
                    println("Received $value")
                    remaining.remove(value)
                }

                println("Remaining: ${remaining.size}: $remaining")
            }
        } finally {
            cluster.close()
        }
    }
}
