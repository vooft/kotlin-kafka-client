package io.github.vooft.kafka.cluster

import io.github.vooft.kafka.common.types.BrokerAddress
import io.github.vooft.kafka.common.types.NodeId
import io.github.vooft.kafka.transport.KafkaConnection
import io.github.vooft.kafka.transport.KafkaTransport
import kotlinx.coroutines.test.runTest
import kotlinx.io.Source
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotSame
import kotlin.test.assertSame

class KafkaDynamicNodesListConnectionPoolTest {

    private val nodeId = NodeId(1)
    private val transport = FakeTransport()
    private val pool = KafkaDynamicNodesListConnectionPool(
        transport = transport,
        nodesRegistry = object : KafkaNodesRegistry {
            override suspend fun nodes(): Nodes = mapOf(nodeId to BrokerAddress("localhost", 9092))
        }
    )

    @Test
    fun should_reuse_open_connection() = runTest {
        val first = pool.acquire(nodeId)
        val second = pool.acquire(nodeId)

        assertSame(first, second)
        assertEquals(1, transport.connectionsCount)
    }

    @Test
    fun should_replace_closed_connection() = runTest {
        val first = pool.acquire(nodeId)
        first.close()

        val second = pool.acquire(nodeId)

        assertNotSame(first, second)
        assertEquals(false, second.isClosed)
        assertEquals(2, transport.connectionsCount)
    }

    private class FakeTransport : KafkaTransport {
        var connectionsCount = 0

        override suspend fun connect(host: String, port: Int): KafkaConnection {
            connectionsCount++
            return FakeConnection()
        }

        override suspend fun close() = Unit
    }

    private class FakeConnection : KafkaConnection {
        override var isClosed = false

        override suspend fun exchange(request: Source): Source = request

        override suspend fun close() {
            isClosed = true
        }
    }
}
