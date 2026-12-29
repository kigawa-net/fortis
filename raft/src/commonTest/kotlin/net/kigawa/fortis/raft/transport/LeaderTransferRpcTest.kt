package net.kigawa.fortis.raft.transport

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import net.kigawa.fortis.raft.transfer.TimeoutNowRequest
import net.kigawa.fortis.raft.transfer.TimeoutNowResponse
import net.kigawa.fortis.raft.transport.codec.GroupRaftRpcMessage
import net.kigawa.fortis.raft.transport.codec.RaftRpcCodec
import net.kigawa.fortis.raft.transport.codec.RaftRpcDecodeResult
import net.kigawa.fortis.raft.transport.codec.RaftRpcMessage

class LeaderTransferRpcTest {
    @Test
    fun timeoutNowRoundTripsAsPlainAndGroupedRpc() {
        val codec = RaftRpcCodec()
        val messages = listOf(
            RaftRpcMessage.TimeoutNow(TimeoutNowRequest(3, "leader-1")),
            RaftRpcMessage.TimeoutNowResult(TimeoutNowResponse(4, true)),
        )
        for (message in messages) {
            val decoded = assertIs<RaftRpcDecodeResult.Success>(codec.decode(codec.encode(message)))
            assertEquals(message, decoded.message)

            val grouped = GroupRaftRpcMessage("group-a", message)
            assertEquals(grouped, codec.decodeGroup(codec.encodeGroup(grouped)))
        }
    }
}
