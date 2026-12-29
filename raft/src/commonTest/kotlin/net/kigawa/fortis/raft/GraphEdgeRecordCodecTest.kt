package net.kigawa.fortis.raft

import net.kigawa.fortis.graph.engine.Edge
import net.kigawa.fortis.graph.engine.EdgeId
import net.kigawa.fortis.graph.engine.GraphId
import net.kigawa.fortis.kv.engine.KeyRef
import net.kigawa.fortis.kv.engine.NamespaceId
import net.kigawa.fortis.raft.batch.BinaryWriter
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals

class GraphEdgeRecordCodecTest {
    private val graph = GraphId(1L)
    private val source = KeyRef(NamespaceId(1L), "a".encodeToByteArray())
    private val target = KeyRef(NamespaceId(1L), "b".encodeToByteArray())
    private val attribute = KeyRef(NamespaceId(9L), "attr".encodeToByteArray())

    @Test
    fun defaultWeightPayloadMatchesLegacyFormatAndDecodesAsOne() {
        val edge = Edge(EdgeId(5L), graph, source, target, "rel", attribute)
        val payload = GraphEdgeRecordCodec.encodePayload(edge)
        val legacy = BinaryWriter().apply {
            long(source.namespaceId.value)
            bytes(source.key)
            long(target.namespaceId.value)
            bytes(target.key)
            string("rel")
            byte(1)
            long(attribute.namespaceId.value)
            bytes(attribute.key)
        }.toByteArray()
        assertContentEquals(legacy, payload)

        val decoded = GraphEdgeRecordCodec.decodePayload(payload, graph, EdgeId(5L))
        assertEquals(edge, decoded)
        assertEquals(Edge.DEFAULT_WEIGHT, decoded.weight)
    }

    @Test
    fun nonDefaultWeightRoundTrips() {
        val edge = Edge(EdgeId(6L), graph, source, target, "rel", null, weight = 42L)
        val payload = GraphEdgeRecordCodec.encodePayload(edge)
        val decoded = GraphEdgeRecordCodec.decodePayload(payload, graph, EdgeId(6L))
        assertEquals(edge, decoded)
        assertEquals(42L, decoded.weight)

        // 0 も既定と区別して保存される
        val zero = Edge(EdgeId(7L), graph, source, target, "rel", null, weight = 0L)
        val zeroDecoded = GraphEdgeRecordCodec.decodePayload(
            GraphEdgeRecordCodec.encodePayload(zero), graph, EdgeId(7L),
        )
        assertEquals(0L, zeroDecoded.weight)
    }
}
