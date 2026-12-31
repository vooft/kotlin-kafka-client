package io.github.vooft.kafka.consumer.offset

import io.github.oshai.kotlinlogging.KotlinLogging
import io.github.vooft.kafka.cluster.KafkaConnectionPool
import io.github.vooft.kafka.cluster.KafkaTopicStateProvider
import io.github.vooft.kafka.common.types.GroupId
import io.github.vooft.kafka.common.types.KafkaTopic
import io.github.vooft.kafka.common.types.PartitionIndex
import io.github.vooft.kafka.common.types.PartitionOffset
import io.github.vooft.kafka.consumer.group.ConsumerGroupMembership
import io.github.vooft.kafka.transport.commitOffset
import io.github.vooft.kafka.transport.common.ErrorCode
import io.github.vooft.kafka.transport.fetchOffset

class ConsumerGroupOffsetProvider(
    override val groupId: GroupId,
    private val topicStateProvider: KafkaTopicStateProvider,
    private val groupMembershipProvider: ConsumerGroupMembershipProvider,
    private val connectionPool: KafkaConnectionPool
) : ConsumerOffsetProvider {

    override val topic: KafkaTopic get() = topicStateProvider.topic

    // TODO: add caching for offsets

    override suspend fun currentOffset(partition: PartitionIndex): PartitionOffset? {
        logger.info { "$groupId: Requesting offset for partition $partition" }

        val membership = groupMembershipProvider.membership()
        val response = connectionPool.acquire(membership.coordinatorNodeId).fetchOffset(groupId, topic, listOf(partition))

        val partitionOffset = response.topics.single().partitions.single()
        if (partitionOffset.errorCode.isRetriable) {
            logger.warn { "$groupId: Offset for partition $partition is not available: ${partitionOffset.errorCode}" }
            return null
        }

        // when group has no committed offset, there is no error and offset is -1
        check(partitionOffset.errorCode == ErrorCode.NO_ERROR) {
            "Error fetching offset for partition $partition: ${partitionOffset.errorCode}"
        }

        return partitionOffset.offset
    }

    override suspend fun commitOffset(partition: PartitionIndex, offset: PartitionOffset): Boolean {
        logger.info { "$groupId: Committing offset for partition $partition: $offset" }

        val membership = groupMembershipProvider.membership()
        val response = connectionPool.acquire(membership.coordinatorNodeId).commitOffset(
            groupId = groupId,
            generationId = membership.generationId,
            memberId = membership.memberId,
            topic = topic,
            offsets = mapOf(partition to offset)
        )

        val errorCode = response.topics.single().partitions.single().errorCode
        if (errorCode.isRetriable || errorCode in REBALANCE_ERRORS) {
            logger.warn { "$groupId: Offset for partition $partition was not committed: $errorCode" }
            return false
        }

        check(errorCode == ErrorCode.NO_ERROR) { "Error committing offset for partition $partition: $errorCode" }
        return true
    }

    companion object {
        private val logger = KotlinLogging.logger {  }

        private val REBALANCE_ERRORS = setOf(
            ErrorCode.REBALANCE_IN_PROGRESS,
            ErrorCode.ILLEGAL_GENERATION,
            ErrorCode.UNKNOWN_MEMBER_ID
        )
    }
}

fun interface ConsumerGroupMembershipProvider {
    suspend fun membership(): ConsumerGroupMembership
}
