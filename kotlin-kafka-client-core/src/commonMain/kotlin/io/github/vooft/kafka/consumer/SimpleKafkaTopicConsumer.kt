package io.github.vooft.kafka.consumer

import io.github.oshai.kotlinlogging.KotlinLogging
import io.github.vooft.kafka.cluster.KafkaConnectionPool
import io.github.vooft.kafka.cluster.KafkaTopicStateProvider
import io.github.vooft.kafka.cluster.RETRY_BACKOFF
import io.github.vooft.kafka.common.types.KafkaTopic
import io.github.vooft.kafka.common.types.NodeId
import io.github.vooft.kafka.common.types.PartitionIndex
import io.github.vooft.kafka.consumer.offset.ConsumerOffsetProvider
import io.github.vooft.kafka.consumer.offset.InMemoryConsumerOffsetProvider
import io.github.vooft.kafka.serialization.common.primitives.toBuffer
import io.github.vooft.kafka.transport.common.ErrorCode
import io.github.vooft.kafka.transport.fetch
import io.github.vooft.kafka.transport.messages.FetchResponseV4
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay

class SimpleKafkaTopicConsumer(
    private val topicStateProvider: KafkaTopicStateProvider,
    private val connectionPool: KafkaConnectionPool,
    private val offsetProvider: ConsumerOffsetProvider = InMemoryConsumerOffsetProvider(topicStateProvider.topic),
    autoCommitOffset: Boolean = true,
    private val coroutineScope: CoroutineScope
) : KafkaTopicConsumer {

    init {
        require(autoCommitOffset) { "Only auto commit offset is supported" }
    }

    override val topic: KafkaTopic get() = topicStateProvider.topic

    override suspend fun consume(): KafkaRecordsBatch {
        val partitionsByNode = topicStateProvider.topicPartitions().entries.groupBy(
            keySelector = { it.value },
            valueTransform = { it.key }
        )

        logger.info { "Consuming topic $topic from partitions: ${partitionsByNode.values.flatten()}" }

        val responses = partitionsByNode.entries.map { (nodeId, partitions) ->
            coroutineScope.async { fetchPartitions(nodeId, partitions) }
        }.awaitAll().filterNotNull()

        val records = responses.flatMap { response ->
            response.topics.flatMap { topic ->
                topic.partitions.flatMap { partition ->
                    partition.batchContainer.value?.let { batchContainer ->
                        batchContainer.batch.value.body.value.records.map { record ->
                            KafkaRecord(
                                partition = partition.partition,
                                offset = batchContainer.firstOffset + record.recordBody.value.offsetDelta.toDecoded(),
                                key = record.recordBody.value.recordKey.toBuffer(),
                                value = record.recordBody.value.recordValue.toBuffer()
                            )
                        }
                    } ?: emptyList()
                }
            }
        }

        refreshTopicIfNeeded(responses)

        // records with a not committed offset will be consumed again, so they must not be returned now
        val committedRecords = records.groupBy { it.partition }
            .filter { (partition, records) -> offsetProvider.commitOffset(partition, records.maxOf { it.offset }) }
            .values
            .flatten()

        return KafkaRecordsBatch(topic, committedRecords)
    }

    private suspend fun fetchPartitions(nodeId: NodeId, partitions: List<PartitionIndex>): FetchResponseV4? {
        val fetchOffsets = buildMap {
            for (partition in partitions) {
                offsetProvider.currentOffset(partition)?.let { put(partition, it + 1) }
            }
        }

        if (fetchOffsets.isEmpty()) {
            delay(RETRY_BACKOFF)
            return null
        }

        return connectionPool.acquire(nodeId).fetch(topic, fetchOffsets)
    }

    private suspend fun refreshTopicIfNeeded(responses: List<FetchResponseV4>) {
        val errors = responses.flatMap { it.topics }
            .flatMap { it.partitions }
            .filter { it.errorCode != ErrorCode.NO_ERROR }
            .associateBy({ it.partition }, { it.errorCode })

        if (errors.isNotEmpty()) {
            logger.warn { "Failed to fetch some of the partitions of $topic: $errors" }
        }

        if (errors.values.any { it in STALE_LAYOUT_ERRORS }) {
            delay(RETRY_BACKOFF)
            topicStateProvider.refresh()
        }
    }

    companion object {
        private val logger = KotlinLogging.logger { }

        private val STALE_LAYOUT_ERRORS = setOf(
            ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
            ErrorCode.LEADER_NOT_AVAILABLE,
            ErrorCode.NOT_LEADER_OR_FOLLOWER
        )
    }
}
