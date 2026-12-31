package io.github.vooft.kafka.cluster

import io.github.vooft.kafka.common.types.KafkaTopic
import io.github.vooft.kafka.common.types.NodeId
import io.github.vooft.kafka.common.types.PartitionIndex
import io.github.vooft.kafka.transport.common.ErrorCode.LEADER_NOT_AVAILABLE
import io.github.vooft.kafka.transport.common.ErrorCode.NO_ERROR
import io.github.vooft.kafka.transport.common.ErrorCode.UNKNOWN_TOPIC_ID
import io.github.vooft.kafka.transport.common.ErrorCode.UNKNOWN_TOPIC_OR_PARTITION
import io.github.vooft.kafka.transport.metadata
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

interface KafkaClusterTopicsRegistry {
    suspend fun topicPartitions(topic: KafkaTopic): Map<PartitionIndex, NodeId>
    suspend fun refresh(topic: KafkaTopic)
}

fun KafkaClusterTopicsRegistry.forTopic(topic: KafkaTopic): KafkaTopicStateProvider = object : KafkaTopicStateProvider {
    override val topic: KafkaTopic = topic
    override suspend fun topicPartitions(): Map<PartitionIndex, NodeId> = topicPartitions(topic)
    override suspend fun refresh() = refresh(topic)
}

class KafkaClusterTopicsRegistryImpl(
    private val connectionPool: KafkaConnectionPool,
) : KafkaClusterTopicsRegistry {

    private val partitionLayouts = mutableMapOf<KafkaTopic, Map<PartitionIndex, NodeId>>()
    private val partitionLayoutsMutex = Mutex()

    // TODO: add background job to refresh

    override suspend fun topicPartitions(topic: KafkaTopic): Map<PartitionIndex, NodeId> {
        // TODO: check for expiry
        return partitionLayoutsMutex.withLock { partitionLayouts[topic] } ?: updatePartitionLayout(topic)
    }

    override suspend fun refresh(topic: KafkaTopic) {
        updatePartitionLayout(topic)
    }

    private suspend fun updatePartitionLayout(topic: KafkaTopic): Map<PartitionIndex, NodeId> {
        // requesting metadata creates a missing topic, but it takes some time until it appears and all partitions have a leader
        val layout = retryWithBackoff("Fetching metadata for $topic") { fetchPartitionLayout(topic) }
        partitionLayoutsMutex.withLock { partitionLayouts[topic] = layout }
        return layout
    }

    private suspend fun fetchPartitionLayout(topic: KafkaTopic): Map<PartitionIndex, NodeId>? {
        val metadata = connectionPool.acquire().metadata(listOf(topic)).topics.single()
        return when (metadata.errorCode) {
            NO_ERROR -> metadata.partitions
                .associateBy({ it.partition }, { it.leader })
                .takeIf { layout -> layout.isNotEmpty() && layout.values.none { it == NO_LEADER } }

            UNKNOWN_TOPIC_ID, UNKNOWN_TOPIC_OR_PARTITION, LEADER_NOT_AVAILABLE -> null

            else -> error("Failed to fetch topic metadata for $topic with error code ${metadata.errorCode}")
        }
    }

    companion object {
        private val NO_LEADER = NodeId(-1)
    }
}
