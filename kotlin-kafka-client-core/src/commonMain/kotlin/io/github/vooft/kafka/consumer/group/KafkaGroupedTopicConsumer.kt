package io.github.vooft.kafka.consumer.group

import io.github.vooft.kafka.cluster.KafkaConnectionPool
import io.github.vooft.kafka.cluster.KafkaTopicStateProvider
import io.github.vooft.kafka.cluster.RETRY_BACKOFF
import io.github.vooft.kafka.common.types.GroupId
import io.github.vooft.kafka.common.types.KafkaTopic
import io.github.vooft.kafka.common.types.MemberId
import io.github.vooft.kafka.common.types.NodeId
import io.github.vooft.kafka.common.types.PartitionIndex
import io.github.vooft.kafka.consumer.KafkaRecordsBatch
import io.github.vooft.kafka.consumer.KafkaTopicConsumer
import io.github.vooft.kafka.consumer.SimpleKafkaTopicConsumer
import io.github.vooft.kafka.consumer.offset.ConsumerGroupOffsetProvider
import io.github.vooft.kafka.transport.common.ErrorCode
import io.github.vooft.kafka.transport.common.ErrorCode.ILLEGAL_GENERATION
import io.github.vooft.kafka.transport.common.ErrorCode.NOT_COORDINATOR
import io.github.vooft.kafka.transport.common.ErrorCode.NO_ERROR
import io.github.vooft.kafka.transport.common.ErrorCode.REBALANCE_IN_PROGRESS
import io.github.vooft.kafka.transport.common.ErrorCode.UNKNOWN_MEMBER_ID
import io.github.vooft.kafka.transport.findGroupCoordinator
import io.github.vooft.kafka.transport.heartbeat
import io.github.vooft.kafka.transport.joinGroup
import io.github.vooft.kafka.transport.messages.SyncGroupResponseV1
import io.github.vooft.kafka.transport.syncGroup
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

class KafkaGroupedTopicConsumer(
    override val topic: KafkaTopic,
    private val groupId: GroupId,
    private val topicStateProvider: KafkaTopicStateProvider,
    private val connectionPool: KafkaConnectionPool,
    private val coroutineScope: CoroutineScope
) : KafkaTopicConsumer {

    // partitions assignment must not change while records are being consumed, otherwise it is possible to commit an offset
    // for a partition that already belongs to another consumer
    private val rebalanceMutex = Mutex()

    @Suppress("detekt:UnusedPrivateProperty")
    private val heartbeatJob = coroutineScope.launch {
        sendHeartbeatInfinite()
    }

    private val consumerMetadata = coroutineScope.async {
        val metadata = rejoinGroup(MemberId.EMPTY)
        MutableStateFlow(metadata)
    }

    private val delegate = SimpleKafkaTopicConsumer(
        topicStateProvider = GroupedTopicMetadataProvider(),
        connectionPool = connectionPool,
        offsetProvider = ConsumerGroupOffsetProvider(
            groupId = groupId,
            topicStateProvider = topicStateProvider,
            groupMembershipProvider = { consumerMetadata.await().value.membership },
            connectionPool = connectionPool
        ),
        coroutineScope = coroutineScope
    )

    override suspend fun consume(): KafkaRecordsBatch {
        consumerMetadata.await()
        return rebalanceMutex.withLock { delegate.consume() }
    }

    private suspend fun rejoinGroup(memberId: MemberId): ExtendedConsumerMetadata {
        var currentMemberId = memberId
        while (true) {
            val joinedGroup = joinGroup(currentMemberId)
            val syncResponse = syncGroup(joinedGroup, joinedGroup.otherMembers)

            when (val errorCode = syncResponse.errorCode) {
                NO_ERROR -> return ExtendedConsumerMetadata(
                    membership = joinedGroup,
                    assignedPartitions = syncResponse.assignment.value?.partitionAssignments?.single()?.partitions?.value ?: listOf(),
                )

                // another member joined or left before this one received its assignment
                REBALANCE_IN_PROGRESS, ILLEGAL_GENERATION -> currentMemberId = joinedGroup.memberId
                UNKNOWN_MEMBER_ID -> currentMemberId = MemberId.EMPTY

                else -> {
                    check(errorCode.isRetriable) { "Sync group failed with error code $errorCode" }
                    currentMemberId = joinedGroup.memberId
                    delay(RETRY_BACKOFF)
                }
            }
        }
    }

    private suspend fun sendHeartbeatInfinite() {
        while (true) {
            delay(5000)

            val metadata = consumerMetadata.await()
            when (val errorCode = sendHeartbeat()) {
                NO_ERROR -> Unit
                REBALANCE_IN_PROGRESS, NOT_COORDINATOR, ILLEGAL_GENERATION -> metadata.rejoin(metadata.value.membership.memberId)
                UNKNOWN_MEMBER_ID -> metadata.rejoin(MemberId.EMPTY)
                else -> check(errorCode.isRetriable) { "Heartbeat failed with error code $errorCode" }
            }
        }
    }

    private suspend fun MutableStateFlow<ExtendedConsumerMetadata>.rejoin(memberId: MemberId) {
        rebalanceMutex.withLock { value = rejoinGroup(memberId) }
    }

    private suspend fun sendHeartbeat(): ErrorCode {
        val metadata = consumerMetadata.await().value

        val connection = connectionPool.acquire(metadata.membership.coordinatorNodeId)
        val response = connection.heartbeat(
            groupId = groupId,
            generationId = metadata.membership.generationId,
            memberId = metadata.membership.memberId
        )

        return response.errorCode
    }

    private suspend fun findCoordinator(): NodeId {
        while (true) { // TODO: better retry
            val connection = connectionPool.acquire()
            val response = connection.findGroupCoordinator(groupId)

            if (response.errorCode.isRetriable) {
                delay(RETRY_BACKOFF)
                continue
            }

            check(response.errorCode == NO_ERROR) { "Find coordinator failed with error code ${response.errorCode}" }

            return response.nodeId
        }
    }

    private suspend fun joinGroup(memberId: MemberId): JoinedGroup {
        var currentMemberId = memberId
        while (true) { // TODO: better retry
            val coordinatorNodeId = findCoordinator()

            val connection = connectionPool.acquire(coordinatorNodeId)

            val response = connection.joinGroup(
                groupId = groupId,
                memberId = currentMemberId,
                topic = topic
            )

            when (val errorCode = response.errorCode) {
                NO_ERROR -> return JoinedGroup(
                    coordinatorNodeId = coordinatorNodeId,
                    memberId = response.memberId,
                    isLeader = response.leaderId == response.memberId,
                    generationId = response.generationId,
                    otherMembers = response.members.map { it.memberId }
                )

                UNKNOWN_MEMBER_ID -> currentMemberId = MemberId.EMPTY

                else -> {
                    check(errorCode.isRetriable) { "Join group failed with error code $errorCode" }
                    delay(RETRY_BACKOFF)
                }
            }
        }
    }

    private suspend fun syncGroup(joinedGroup: JoinedGroup, memberIds: Collection<MemberId>): SyncGroupResponseV1 {
        val partitions = topicStateProvider.topicPartitions()

        val assignments = when (joinedGroup.isLeader) {
            true -> RoundRobinConsumerPartitionAssigner.assign(
                partitions = partitions.keys.toList(),
                members = memberIds.toList()
            )

            false -> mapOf()
        }

        val connection = connectionPool.acquire(joinedGroup.coordinatorNodeId)
        return connection.syncGroup(
            groupId = groupId,
            topic = topic,
            generationId = joinedGroup.generationId,
            currentMemberId = joinedGroup.memberId,
            assignments = assignments
        )
    }

    inner class GroupedTopicMetadataProvider : KafkaTopicStateProvider {
        override val topic: KafkaTopic get() = this@KafkaGroupedTopicConsumer.topic
        override suspend fun topicPartitions(): Map<PartitionIndex, NodeId> {
            val assignedPartitions = consumerMetadata.await().value.assignedPartitions
            return topicStateProvider.topicPartitions().filterKeys { it in assignedPartitions }
        }

        override suspend fun refresh() = topicStateProvider.refresh()
    }
}
