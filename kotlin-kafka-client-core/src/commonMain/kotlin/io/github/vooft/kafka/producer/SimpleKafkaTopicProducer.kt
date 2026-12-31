package io.github.vooft.kafka.producer

import io.github.oshai.kotlinlogging.KotlinLogging
import io.github.vooft.kafka.cluster.KafkaConnectionPool
import io.github.vooft.kafka.cluster.KafkaTopicStateProvider
import io.github.vooft.kafka.cluster.MAX_ATTEMPTS
import io.github.vooft.kafka.cluster.RETRY_BACKOFF
import io.github.vooft.kafka.common.types.KafkaTopic
import io.github.vooft.kafka.common.types.NodeId
import io.github.vooft.kafka.common.types.PartitionIndex
import io.github.vooft.kafka.transport.ProduceRecord
import io.github.vooft.kafka.transport.common.ErrorCode
import io.github.vooft.kafka.transport.produce
import kotlinx.coroutines.delay
import kotlinx.io.Source
import kotlinx.io.readByteArray

class SimpleKafkaTopicProducer(
    override val topic: KafkaTopic,
    private val topicStateProvider: KafkaTopicStateProvider,
    private val connectionPool: KafkaConnectionPool
) : KafkaTopicProducer {

    override suspend fun send(key: Source, value: Source): RecordMetadata {
        repeat(MAX_ATTEMPTS - 1) {
            val result = trySend(key, value)
            if (result.errorCode !in RETRIABLE_ERRORS) {
                return result
            }

            logger.debug { "Failed to send a record to $topic, will retry: ${result.errorCode}" }
            delay(RETRY_BACKOFF)
            topicStateProvider.refresh()
        }

        return trySend(key, value)
    }

    private suspend fun trySend(key: Source, value: Source): RecordMetadata {
        // TODO: add support for custom-provided partition
        val (partition, node) = topicStateProvider.determinePartition(key)
        val connection = connectionPool.acquire(node)

        val response = connection.produce(topic, mapOf(partition to listOf(ProduceRecord(key, value))))

        return RecordMetadata(
            topic = response.topics.single().topic,
            partition = response.topics.single().partitions.single().index,
            errorCode = response.topics.single().partitions.single().errorCode
        )
    }

    private suspend fun KafkaTopicStateProvider.determinePartition(key: Source): Pair<PartitionIndex, NodeId> {
        // TODO: use murmur
        val partitionToNodeMap = topicPartitions()
        val partitions = partitionToNodeMap.keys.sortedBy { it.value }

        val keyBytes = key.peek().readByteArray()
        val keyHash = keyBytes.fold(0) { acc, byte -> acc + byte.toInt() }

        val selectedPartition = partitions[keyHash % partitions.size]
        return selectedPartition to partitionToNodeMap.getValue(selectedPartition)
    }

    companion object {
        private val logger = KotlinLogging.logger { }

        /**
         * Errors guaranteeing that the record was not appended, so it is safe to send it again without producing a duplicate.
         *
         * They are expected for a just created topic, because brokers don't learn about it simultaneously.
         */
        private val RETRIABLE_ERRORS = setOf(
            ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
            ErrorCode.LEADER_NOT_AVAILABLE,
            ErrorCode.NOT_LEADER_OR_FOLLOWER,
            ErrorCode.NOT_ENOUGH_REPLICAS
        )
    }
}
