package net.kigawa.fortis.raft.transport.codec

import net.kigawa.fortis.raft.RaftCommand
import net.kigawa.fortis.raft.batch.BinaryWriter
import net.kigawa.fortis.raft.batch.ConditionalBatchCodec
import net.kigawa.fortis.raft.append.AppendEntriesRequest
import net.kigawa.fortis.raft.append.AppendEntriesResponse
import net.kigawa.fortis.raft.kv.KvApiCodec
import net.kigawa.fortis.raft.txn.ParticipantProposalOutcome
import net.kigawa.fortis.raft.log.RaftLogEntry
import net.kigawa.fortis.raft.log.RaftLogEntryPayload
import net.kigawa.fortis.raft.snapshot.InstallSnapshotChunk
import net.kigawa.fortis.raft.snapshot.InstallSnapshotChunkResponse
import net.kigawa.fortis.raft.snapshot.InstallSnapshotRequest
import net.kigawa.fortis.raft.snapshot.InstallSnapshotResponse
import net.kigawa.fortis.raft.snapshot.SnapshotMetadata
import net.kigawa.fortis.raft.transfer.TimeoutNowRequest
import net.kigawa.fortis.raft.transfer.TimeoutNowResponse
import net.kigawa.fortis.raft.transport.RaftTransportException
import net.kigawa.fortis.raft.vote.RequestVoteRequest
import kotlin.text.CharacterCodingException
import net.kigawa.fortis.raft.vote.RequestVoteResponse

class RaftRpcCodec(
    val version: Byte = 1,
    val maxPayloadLength: Int = DEFAULT_MAX_PAYLOAD_LENGTH,
) {
    val headerSize: Int = HEADER_SIZE

    init {
        require(maxPayloadLength >= 0) {
            "Maximum RPC payload length must not be negative"
        }
        require(maxPayloadLength <= Int.MAX_VALUE - HEADER_SIZE) {
            "Maximum RPC payload length is too large"
        }
    }

    fun encode(message: RaftRpcMessage): ByteArray {
        val type: Byte
        val payload = when (message) {
            is RaftRpcMessage.SnapshotChunk -> {
                type = RaftRpcMessageType.INSTALL_SNAPSHOT_CHUNK
                val chunk = message.chunk
                val encoded = encodeInstallSnapshot(InstallSnapshotRequest(chunk.term, chunk.leaderId, chunk.metadata, chunk.data))
                ByteArray(requirePayloadSize(encoded.size + 9)).also {
                    encoded.copyInto(it)
                    writeLong(it, encoded.size, chunk.offset)
                    writeBoolean(it, encoded.size + 8, chunk.isLast)
                }
            }
            is RaftRpcMessage.SnapshotChunkResult -> {
                type = RaftRpcMessageType.INSTALL_SNAPSHOT_CHUNK_RESPONSE
                ByteArray(requirePayloadSize(17)).also {
                    writeLong(it, 0, message.response.term)
                    writeBoolean(it, 8, message.response.accepted)
                    writeLong(it, 9, message.response.nextOffset)
                }
            }
            is RaftRpcMessage.RequestVote -> {
                type = RaftRpcMessageType.REQUEST_VOTE_REQUEST
                encodeRequestVote(message.request)
            }

            is RaftRpcMessage.RequestVoteResult -> {
                type = RaftRpcMessageType.REQUEST_VOTE_RESPONSE
                encodeRequestVoteResponse(message.response)
            }

            is RaftRpcMessage.AppendEntries -> {
                type = RaftRpcMessageType.APPEND_ENTRIES_REQUEST
                encodeAppendEntries(message.request)
            }

            is RaftRpcMessage.AppendEntriesResult -> {
                type = RaftRpcMessageType.APPEND_ENTRIES_RESPONSE
                encodeAppendEntriesResponse(message.response)
            }

            is RaftRpcMessage.InstallSnapshot -> {
                type = RaftRpcMessageType.INSTALL_SNAPSHOT_REQUEST
                encodeInstallSnapshot(message.request)
            }

            is RaftRpcMessage.InstallSnapshotResult -> {
                type = RaftRpcMessageType.INSTALL_SNAPSHOT_RESPONSE
                encodeInstallSnapshotResponse(message.response)
            }

            is RaftRpcMessage.TimeoutNow -> {
                type = RaftRpcMessageType.TIMEOUT_NOW_REQUEST
                encodeTimeoutNow(message.request)
            }

            is RaftRpcMessage.TimeoutNowResult -> {
                type = RaftRpcMessageType.TIMEOUT_NOW_RESPONSE
                encodeTimeoutNowResponse(message.response)
            }

            is RaftRpcMessage.ForwardProposal -> {
                type = RaftRpcMessageType.FORWARD_PROPOSAL_REQUEST
                encodeForwardProposal(message)
            }

            is RaftRpcMessage.ForwardProposalResult -> {
                type = RaftRpcMessageType.FORWARD_PROPOSAL_RESPONSE
                // 応答は KV API の codec でそのまま載せる
                KvApiCodec.encodeResponse(message.response)
            }

            is RaftRpcMessage.ForwardParticipantProposal -> {
                type = RaftRpcMessageType.FORWARD_PARTICIPANT_PROPOSAL_REQUEST
                encodeForwardParticipantProposal(message)
            }

            is RaftRpcMessage.ForwardParticipantProposalResult -> {
                type = RaftRpcMessageType.FORWARD_PARTICIPANT_PROPOSAL_RESPONSE
                encodeForwardParticipantProposalResult(message.outcome)
            }
        }
        require(payload.size <= maxPayloadLength) {
            "Raft RPC payload is too large: ${payload.size}"
        }

        return frame(type, payload)
    }

    /** グループ付きフレームを符号化する。既存 RPC の型とペイロードを内包する。 */
    fun encodeGroup(message: GroupRaftRpcMessage): ByteArray {
        val id = message.groupId.encodeToByteArray(throwOnInvalidSequence = true)
        val inner = encode(message.message)
        val payloadSize = 5L + id.size + inner.size - headerSize
        require(payloadSize <= maxPayloadLength) { "Raft group RPC payload is too large: $payloadSize" }
        val payload = ByteArray(payloadSize.toInt())
        writeInt(payload, 0, id.size)
        id.copyInto(payload, 4)
        payload[4 + id.size] = inner[5]
        inner.copyInto(payload, 5 + id.size, startIndex = headerSize)
        return frame(RaftRpcMessageType.GROUP, payload)
    }

    /** グループ付きフレームを一件復号する。不正なフレームは拒否する。 */
    fun decodeGroup(frame: ByteArray): GroupRaftRpcMessage {
        if (frame.size < headerSize + 5 || !isGroupFrame(frame) || frame[4] != version) {
            throw RaftTransportException("Invalid Raft group RPC header")
        }
        val payloadSize = readInt(frame, 6)
        if (payloadSize != frame.size - headerSize || payloadSize > maxPayloadLength) {
            throw RaftTransportException("Invalid Raft group RPC payload length")
        }
        val idSize = readInt(frame, headerSize)
        if (idSize !in 1..(payloadSize - 5)) {
            throw RaftTransportException("Invalid Raft group ID length")
        }
        val idStart = headerSize + 4
        val typeOffset = idStart + idSize
        val id = try {
            frame.decodeToString(idStart, typeOffset, throwOnInvalidSequence = true)
        } catch (cause: CharacterCodingException) {
            throw RaftTransportException("Invalid Raft group ID encoding", cause)
        }
        return when (val result = decodePayload(frame[typeOffset], frame, typeOffset + 1, frame.size)) {
            is PayloadResult.Success -> GroupRaftRpcMessage(id, result.message)
            is PayloadResult.Corrupted -> throw RaftTransportException(result.reason)
        }
    }

    internal fun isGroupFrame(frame: ByteArray): Boolean =
        frame.size >= headerSize && frame[5] == RaftRpcMessageType.GROUP &&
            MAGIC.indices.all { frame[it] == MAGIC[it] }

    private fun frame(type: Byte, payload: ByteArray): ByteArray {
        val frame = ByteArray(headerSize + payload.size)
        MAGIC.copyInto(frame)
        frame[4] = version
        frame[5] = type
        writeInt(frame, 6, payload.size)
        payload.copyInto(frame, headerSize)
        return frame
    }

    fun decode(
        data: ByteArray,
        offset: Int = 0,
    ): RaftRpcDecodeResult {
        if (offset < 0 || offset > data.size) {
            return RaftRpcDecodeResult.Corrupted("Invalid offset: $offset")
        }
        if (data.size - offset < headerSize) {
            return RaftRpcDecodeResult.Incomplete
        }
        for (index in MAGIC.indices) {
            if (data[offset + index] != MAGIC[index]) {
                return RaftRpcDecodeResult.Corrupted("Invalid Raft RPC magic")
            }
        }
        val storedVersion = data[offset + 4]
        if (storedVersion != version) {
            return RaftRpcDecodeResult.Corrupted(
                "Unsupported Raft RPC version: $storedVersion",
            )
        }
        val type = data[offset + 5]
        if (type !in MESSAGE_TYPES) {
            return RaftRpcDecodeResult.Corrupted(
                "Unknown Raft RPC message type: $type",
            )
        }
        val payloadLength = readInt(data, offset + 6)
        if (payloadLength < 0) {
            return RaftRpcDecodeResult.Corrupted(
                "Invalid Raft RPC payload length: $payloadLength",
            )
        }
        if (payloadLength > maxPayloadLength) {
            return RaftRpcDecodeResult.Corrupted(
                "Raft RPC payload is too large: $payloadLength",
            )
        }
        val frameSize = headerSize.toLong() + payloadLength.toLong()
        if (data.size.toLong() - offset.toLong() < frameSize) {
            return RaftRpcDecodeResult.Incomplete
        }

        val payloadOffset = offset + headerSize
        val payloadEnd = payloadOffset + payloadLength
        val message = decodePayload(type, data, payloadOffset, payloadEnd)
        return when (message) {
            is PayloadResult.Success -> RaftRpcDecodeResult.Success(
                message.message,
                frameSize.toInt(),
            )

            is PayloadResult.Corrupted -> RaftRpcDecodeResult.Corrupted(message.reason)
        }
    }

    private fun encodeRequestVote(request: RequestVoteRequest): ByteArray {
        requireTerm(request.term)
        require(request.lastLogIndex >= 0) { "Last log index must not be negative" }
        requireTerm(request.lastLogTerm)
        val candidateId = request.candidateId.encodeToByteArray()
        require(candidateId.size <= Int.MAX_VALUE - 28) {
            "Candidate ID is too large"
        }
        val payload = ByteArray(requirePayloadSize(28 + candidateId.size))
        writeLong(payload, 0, request.term)
        writeInt(payload, 8, candidateId.size)
        candidateId.copyInto(payload, 12)
        writeLong(payload, 12 + candidateId.size, request.lastLogIndex)
        writeLong(payload, 20 + candidateId.size, request.lastLogTerm)
        return payload
    }

    private fun encodeForwardProposal(message: RaftRpcMessage.ForwardProposal): ByteArray {
        require(message.senderId.isNotEmpty()) { "Forward proposal sender must not be empty" }
        require(message.principal.isNotEmpty()) { "Forward proposal principal must not be empty" }
        val sender = message.senderId.encodeToByteArray(throwOnInvalidSequence = true)
        val principal = message.principal.encodeToByteArray(throwOnInvalidSequence = true)
        val request = KvApiCodec.encodeRequest(message.request)
        val payload = ByteArray(requirePayloadSize(8 + sender.size + principal.size + request.size))
        writeInt(payload, 0, sender.size)
        sender.copyInto(payload, 4)
        writeInt(payload, 4 + sender.size, principal.size)
        principal.copyInto(payload, 8 + sender.size)
        request.copyInto(payload, 8 + sender.size + principal.size)
        return payload
    }

    private fun encodeForwardParticipantProposal(message: RaftRpcMessage.ForwardParticipantProposal): ByteArray {
        require(message.senderId.isNotEmpty()) { "Forward participant proposal sender must not be empty" }
        val sender = message.senderId.encodeToByteArray(throwOnInvalidSequence = true)
        val request = ConditionalBatchCodec.encode(message.request)
        val payload = ByteArray(requirePayloadSize(4 + sender.size + request.size))
        writeInt(payload, 0, sender.size)
        sender.copyInto(payload, 4)
        request.copyInto(payload, 4 + sender.size)
        return payload
    }

    private fun encodeForwardParticipantProposalResult(outcome: ParticipantProposalOutcome): ByteArray =
        when (outcome) {
            is ParticipantProposalOutcome.Settled -> ByteArray(14).also {
                it[0] = OUTCOME_SETTLED
                writeBoolean(it, 1, outcome.applied)
                writeInt(it, 2, outcome.failedCondition)
                writeLong(it, 6, outcome.observedRevision)
            }
            ParticipantProposalOutcome.DigestMismatch -> byteArrayOf(OUTCOME_DIGEST_MISMATCH)
            ParticipantProposalOutcome.OutcomeUnknown -> byteArrayOf(OUTCOME_UNKNOWN)
        }

    private fun encodeTimeoutNow(request: TimeoutNowRequest): ByteArray {
        requireTerm(request.term)
        val leaderId = request.leaderId.encodeToByteArray()
        require(leaderId.size <= Int.MAX_VALUE - 12) { "Leader ID is too large" }
        val payload = ByteArray(requirePayloadSize(12 + leaderId.size))
        writeLong(payload, 0, request.term)
        writeInt(payload, 8, leaderId.size)
        leaderId.copyInto(payload, 12)
        return payload
    }

    private fun encodeTimeoutNowResponse(response: TimeoutNowResponse): ByteArray {
        requireTerm(response.term)
        return ByteArray(requirePayloadSize(9)).also { payload ->
            writeLong(payload, 0, response.term)
            writeBoolean(payload, 8, response.accepted)
        }
    }

    private fun encodeRequestVoteResponse(response: RequestVoteResponse): ByteArray {
        requireTerm(response.term)
        return ByteArray(requirePayloadSize(9)).also { payload ->
            writeLong(payload, 0, response.term)
            writeBoolean(payload, 8, response.voteGranted)
        }
    }

    private fun encodeAppendEntries(request: AppendEntriesRequest): ByteArray {
        requireTerm(request.term)
        require(request.prevLogIndex >= 0) { "Previous log index must not be negative" }
        requireTerm(request.prevLogTerm)
        require(request.leaderCommit >= 0) { "Leader commit index must not be negative" }
        val leaderId = request.leaderId.encodeToByteArray()
        val entrySizes = request.entries.map(::entryEncodedSize)
        val payloadSize = 40L + leaderId.size + entrySizes.sumOf { it.toLong() }
        require(payloadSize <= Int.MAX_VALUE) { "AppendEntries payload is too large" }
        val payload = ByteArray(requirePayloadSize(payloadSize.toInt()))
        var cursor = 0
        writeLong(payload, cursor, request.term)
        cursor += 8
        writeInt(payload, cursor, leaderId.size)
        cursor += 4
        leaderId.copyInto(payload, cursor)
        cursor += leaderId.size
        writeLong(payload, cursor, request.prevLogIndex)
        cursor += 8
        writeLong(payload, cursor, request.prevLogTerm)
        cursor += 8
        writeLong(payload, cursor, request.leaderCommit)
        cursor += 8
        writeInt(payload, cursor, request.entries.size)
        cursor += 4
        for ((index, entry) in request.entries.withIndex()) {
            encodeEntry(entry, payload, cursor)
            cursor += entrySizes[index]
        }
        return payload
    }

    private fun encodeAppendEntriesResponse(response: AppendEntriesResponse): ByteArray {
        requireTerm(response.term)
        return ByteArray(requirePayloadSize(9)).also { payload ->
            writeLong(payload, 0, response.term)
            writeBoolean(payload, 8, response.success)
        }
    }

    /**
     * 単一メッセージの InstallSnapshot 要求を符号化する。
     * 既存形式として本文全体を1フレームに載せる。
     */
    private fun encodeInstallSnapshot(request: InstallSnapshotRequest): ByteArray {
        requireTerm(request.term)
        val leaderId = request.leaderId.encodeToByteArray()
        val payloadSize = 32L + leaderId.size + request.data.size
        require(payloadSize <= Int.MAX_VALUE) { "InstallSnapshot payload is too large" }
        val payload = ByteArray(requirePayloadSize(payloadSize.toInt()))
        var cursor = 0
        writeLong(payload, cursor, request.term)
        cursor += 8
        writeInt(payload, cursor, leaderId.size)
        cursor += 4
        leaderId.copyInto(payload, cursor)
        cursor += leaderId.size
        writeLong(payload, cursor, request.metadata.lastIncludedIndex)
        cursor += 8
        writeLong(payload, cursor, request.metadata.lastIncludedTerm)
        cursor += 8
        writeInt(payload, cursor, request.data.size)
        cursor += 4
        request.data.copyInto(payload, cursor)
        return payload
    }

    private fun encodeInstallSnapshotResponse(response: InstallSnapshotResponse): ByteArray {
        requireTerm(response.term)
        return ByteArray(requirePayloadSize(8)).also { payload ->
            writeLong(payload, 0, response.term)
        }
    }

    private fun entryEncodedSize(entry: RaftLogEntry): Int {
        val valueLength = when (val command = entry.command) {
            is RaftCommand.Put -> command.value.size
            is RaftCommand.Delete -> 0
            is RaftCommand.ConditionalBatch -> 0
            null -> 0
        }
        val keyLength = when (val command = entry.command) {
            is RaftCommand.Put -> command.key.size
            is RaftCommand.Delete -> command.key.size
            is RaftCommand.ConditionalBatch -> ConditionalBatchCodec.encode(command.request).size
            null -> if (entry.garbageCollectionSafePoint == null) 0 else Long.SIZE_BYTES
        }
        val entrySize = 25L + keyLength + valueLength
        require(entrySize <= Int.MAX_VALUE) { "Raft RPC log entry is too large" }
        return entrySize.toInt()
    }

    private fun encodeEntry(
        entry: RaftLogEntry,
        buffer: ByteArray,
        offset: Int,
    ) {
        val commandType: Byte
        val key: ByteArray
        val value: ByteArray?
        when (val payload = entry.payload) {
            is RaftLogEntryPayload.Command -> when (val command = payload.command) {
                is RaftCommand.Put -> {
                    commandType = PUT
                    key = command.key
                    value = command.value
                }

                is RaftCommand.Delete -> {
                    commandType = DELETE
                    key = command.key
                    value = null
                }

                is RaftCommand.ConditionalBatch -> {
                    commandType = CONDITIONAL_BATCH
                    key = ConditionalBatchCodec.encode(command.request)
                    value = null
                }
            }

            RaftLogEntryPayload.NoOp -> {
                val safePoint = entry.garbageCollectionSafePoint
                commandType = if (safePoint == null) NO_OP else COLLECT_GARBAGE
                key = if (safePoint == null) byteArrayOf() else BinaryWriter().apply { long(safePoint) }.toByteArray()
                value = null
            }
        }
        val valueLength = value?.size ?: -1
        writeLong(buffer, offset, entry.index)
        writeLong(buffer, offset + 8, entry.term)
        buffer[offset + 16] = commandType
        writeInt(buffer, offset + 17, key.size)
        writeInt(buffer, offset + 21, valueLength)
        key.copyInto(buffer, offset + 25)
        value?.copyInto(buffer, offset + 25 + key.size)
    }

    private fun decodePayload(
        type: Byte,
        data: ByteArray,
        start: Int,
        end: Int,
    ): PayloadResult = when (type) {
        RaftRpcMessageType.INSTALL_SNAPSHOT_CHUNK -> decodeSnapshotChunk(data, start, end)
        RaftRpcMessageType.INSTALL_SNAPSHOT_CHUNK_RESPONSE -> {
            if (end - start != 17) corrupted("Invalid chunk response length")
            else {
                val term = readLong(data, start)
                val accepted = readBoolean(data[start + 8])
                val next = readLong(data, start + 9)
                if (term < 0 || accepted == null || next < 0) corrupted("Invalid chunk response")
                else PayloadResult.Success(RaftRpcMessage.SnapshotChunkResult(InstallSnapshotChunkResponse(term, accepted, next)))
            }
        }
        RaftRpcMessageType.REQUEST_VOTE_REQUEST -> decodeRequestVote(data, start, end)
        RaftRpcMessageType.REQUEST_VOTE_RESPONSE -> decodeRequestVoteResponse(data, start, end)
        RaftRpcMessageType.APPEND_ENTRIES_REQUEST -> decodeAppendEntries(data, start, end)
        RaftRpcMessageType.APPEND_ENTRIES_RESPONSE -> decodeAppendEntriesResponse(data, start, end)
        RaftRpcMessageType.INSTALL_SNAPSHOT_REQUEST -> decodeInstallSnapshot(data, start, end)
        RaftRpcMessageType.INSTALL_SNAPSHOT_RESPONSE -> decodeInstallSnapshotResponse(data, start, end)
        RaftRpcMessageType.TIMEOUT_NOW_REQUEST -> decodeTimeoutNow(data, start, end)
        RaftRpcMessageType.TIMEOUT_NOW_RESPONSE -> decodeTimeoutNowResponse(data, start, end)
        RaftRpcMessageType.FORWARD_PROPOSAL_REQUEST -> decodeForwardProposal(data, start, end)
        RaftRpcMessageType.FORWARD_PROPOSAL_RESPONSE -> decodeForwardProposalResponse(data, start, end)
        RaftRpcMessageType.FORWARD_PARTICIPANT_PROPOSAL_REQUEST -> decodeForwardParticipantProposal(data, start, end)
        RaftRpcMessageType.FORWARD_PARTICIPANT_PROPOSAL_RESPONSE -> decodeForwardParticipantProposalResult(data, start, end)
        else -> corrupted("Unknown Raft RPC message type: $type")
    }

    private fun decodeForwardProposal(data: ByteArray, start: Int, end: Int): PayloadResult {
        if (end - start < 9) return corrupted("Truncated forward proposal payload")
        val senderSize = readInt(data, start)
        if (senderSize <= 0 || start + 4 + senderSize > end) return corrupted("Invalid forward proposal sender length")
        val sender = decodeString(data, start + 4, start + 4 + senderSize)
            ?: return corrupted("Invalid forward proposal sender encoding")
        val principalSize = readInt(data, start + 4 + senderSize)
        if (principalSize <= 0 || start + 8 + senderSize + principalSize > end) return corrupted("Invalid forward proposal principal length")
        val principal = decodeString(data, start + 8 + senderSize, start + 8 + senderSize + principalSize)
            ?: return corrupted("Invalid forward proposal principal encoding")
        val requestStart = start + 8 + senderSize + principalSize
        val request = try {
            KvApiCodec.decodeRequest(data.copyOfRange(requestStart, end))
        } catch (failure: Exception) {
            return corrupted("Invalid forward proposal request: ${failure.message}")
        }
        return PayloadResult.Success(RaftRpcMessage.ForwardProposal(sender, principal, request))
    }

    private fun decodeForwardProposalResponse(data: ByteArray, start: Int, end: Int): PayloadResult {
        val response = try {
            KvApiCodec.decodeResponse(data.copyOfRange(start, end))
        } catch (failure: Exception) {
            return corrupted("Invalid forward proposal response: ${failure.message}")
        }
        return PayloadResult.Success(RaftRpcMessage.ForwardProposalResult(response))
    }

    private fun decodeForwardParticipantProposal(data: ByteArray, start: Int, end: Int): PayloadResult {
        if (end - start < 5) return corrupted("Truncated forward participant proposal payload")
        val senderSize = readInt(data, start)
        if (senderSize <= 0 || start + 4 + senderSize >= end) {
            return corrupted("Invalid forward participant proposal sender length")
        }
        val sender = decodeString(data, start + 4, start + 4 + senderSize)
            ?: return corrupted("Invalid forward participant proposal sender encoding")
        val requestStart = start + 4 + senderSize
        val request = try {
            ConditionalBatchCodec.decode(data.copyOfRange(requestStart, end))
        } catch (failure: Exception) {
            return corrupted("Invalid forward participant proposal request: ${failure.message}")
        }
        return PayloadResult.Success(RaftRpcMessage.ForwardParticipantProposal(sender, request))
    }

    private fun decodeForwardParticipantProposalResult(data: ByteArray, start: Int, end: Int): PayloadResult {
        if (start >= end) return corrupted("Truncated forward participant proposal result")
        val outcome = when (data[start]) {
            OUTCOME_SETTLED -> {
                if (end - start != 14) return corrupted("Invalid forward participant proposal result length")
                val applied = readBoolean(data[start + 1])
                    ?: return corrupted("Invalid forward participant proposal applied flag")
                ParticipantProposalOutcome.Settled(
                    applied = applied,
                    failedCondition = readInt(data, start + 2),
                    observedRevision = readLong(data, start + 6),
                )
            }

            OUTCOME_DIGEST_MISMATCH -> {
                if (end - start != 1) return corrupted("Invalid forward participant proposal result length")
                ParticipantProposalOutcome.DigestMismatch
            }

            OUTCOME_UNKNOWN -> {
                if (end - start != 1) return corrupted("Invalid forward participant proposal result length")
                ParticipantProposalOutcome.OutcomeUnknown
            }

            else -> return corrupted("Unknown forward participant proposal outcome: ${data[start]}")
        }
        return PayloadResult.Success(RaftRpcMessage.ForwardParticipantProposalResult(outcome))
    }

    private fun decodeTimeoutNow(data: ByteArray, start: Int, end: Int): PayloadResult {
        if (end - start < 12) return corrupted("Truncated TimeoutNow payload")
        val term = readLong(data, start)
        if (term < 0) return corrupted("Invalid TimeoutNow term: $term")
        val leaderLength = readInt(data, start + 8)
        if (leaderLength <= 0) return corrupted("Invalid TimeoutNow leader ID length: $leaderLength")
        val expectedSize = 12L + leaderLength
        if (expectedSize != end.toLong() - start) return corrupted("Invalid TimeoutNow payload length")
        val leaderId = decodeString(data, start + 12, start + 12 + leaderLength)
            ?: return corrupted("Leader ID is not valid UTF-8")
        return PayloadResult.Success(RaftRpcMessage.TimeoutNow(TimeoutNowRequest(term, leaderId)))
    }

    private fun decodeTimeoutNowResponse(data: ByteArray, start: Int, end: Int): PayloadResult {
        if (end - start != 9) return corrupted("Invalid TimeoutNow response length")
        val term = readLong(data, start)
        val accepted = readBoolean(data[start + 8])
        if (term < 0 || accepted == null) return corrupted("Invalid TimeoutNow response")
        return PayloadResult.Success(RaftRpcMessage.TimeoutNowResult(TimeoutNowResponse(term, accepted)))
    }

    private fun decodeSnapshotChunk(data: ByteArray, start: Int, end: Int): PayloadResult {
        if (end - start < MIN_SNAPSHOT_SIZE + 9) return corrupted("Truncated snapshot chunk")
        val decoded = decodeInstallSnapshot(data, start, end - 9)
        if (decoded !is PayloadResult.Success) return decoded
        val request = (decoded.message as RaftRpcMessage.InstallSnapshot).request
        val offset = readLong(data, end - 9)
        val last = readBoolean(data[end - 1]) ?: return corrupted("Invalid chunk terminator")
        if (offset < 0 || (!last && request.data.isEmpty())) return corrupted("Invalid chunk offset or data")
        return PayloadResult.Success(RaftRpcMessage.SnapshotChunk(InstallSnapshotChunk(
            request.term, request.leaderId, request.metadata, offset, request.data, last,
        )))
    }

    private fun decodeRequestVote(data: ByteArray, start: Int, end: Int): PayloadResult {
        if (end - start < 28) return corrupted("Truncated RequestVote payload")
        val term = readLong(data, start)
        val candidateLength = readInt(data, start + 8)
        if (term < 0) return corrupted("Invalid RequestVote term: $term")
        if (candidateLength < 0) return corrupted("Invalid candidate ID length: $candidateLength")
        val expectedSize = 28L + candidateLength
        if (expectedSize != end.toLong() - start) {
            return corrupted("Invalid RequestVote payload length")
        }
        val candidateEnd = start + 12 + candidateLength
        val candidateId = decodeString(data, start + 12, candidateEnd)
            ?: return corrupted("Candidate ID is not valid UTF-8")
        val lastLogIndex = readLong(data, candidateEnd)
        val lastLogTerm = readLong(data, candidateEnd + 8)
        if (lastLogIndex < 0) return corrupted("Invalid last log index: $lastLogIndex")
        if (lastLogTerm < 0) return corrupted("Invalid last log term: $lastLogTerm")
        return PayloadResult.Success(
            RaftRpcMessage.RequestVote(
                RequestVoteRequest(term, candidateId, lastLogIndex, lastLogTerm),
            ),
        )
    }

    private fun decodeRequestVoteResponse(
        data: ByteArray,
        start: Int,
        end: Int,
    ): PayloadResult {
        if (end - start != 9) return corrupted("Invalid RequestVote response length")
        val term = readLong(data, start)
        if (term < 0) return corrupted("Invalid RequestVote response term: $term")
        val granted = readBoolean(data[start + 8])
            ?: return corrupted("Invalid voteGranted value")
        return PayloadResult.Success(
            RaftRpcMessage.RequestVoteResult(RequestVoteResponse(term, granted)),
        )
    }

    private fun decodeAppendEntries(data: ByteArray, start: Int, end: Int): PayloadResult {
        if (end - start < 40) return corrupted("Truncated AppendEntries payload")
        var cursor = start
        val term = readLong(data, cursor)
        cursor += 8
        val leaderLength = readInt(data, cursor)
        cursor += 4
        if (term < 0) return corrupted("Invalid AppendEntries term: $term")
        if (leaderLength < 0) return corrupted("Invalid leader ID length: $leaderLength")
        if (leaderLength.toLong() > end.toLong() - cursor - 28L) {
            return corrupted("Invalid AppendEntries payload length")
        }
        val leaderEnd = cursor + leaderLength
        val leaderId = decodeString(data, cursor, leaderEnd)
            ?: return corrupted("Leader ID is not valid UTF-8")
        cursor = leaderEnd
        val prevLogIndex = readLong(data, cursor)
        cursor += 8
        val prevLogTerm = readLong(data, cursor)
        cursor += 8
        val leaderCommit = readLong(data, cursor)
        cursor += 8
        val entryCount = readInt(data, cursor)
        cursor += 4
        if (prevLogIndex < 0) return corrupted("Invalid previous log index: $prevLogIndex")
        if (prevLogTerm < 0) return corrupted("Invalid previous log term: $prevLogTerm")
        if (leaderCommit < 0) return corrupted("Invalid leader commit index: $leaderCommit")
        if (entryCount < 0) return corrupted("Invalid entry count: $entryCount")
        if (entryCount > (end - cursor) / MIN_ENTRY_SIZE) {
            return corrupted("Entry count exceeds AppendEntries payload")
        }
        val entries = ArrayList<RaftLogEntry>(entryCount)
        repeat(entryCount) {
            val decoded = decodeEntry(data, cursor, end)
            when (decoded) {
                is EntryResult.Success -> {
                    entries.add(decoded.entry)
                    cursor += decoded.bytesRead
                }

                is EntryResult.Corrupted -> return corrupted(decoded.reason)
            }
        }
        if (cursor != end) return corrupted("Trailing bytes in AppendEntries payload")
        return PayloadResult.Success(
            RaftRpcMessage.AppendEntries(
                AppendEntriesRequest(
                    term,
                    leaderId,
                    prevLogIndex,
                    prevLogTerm,
                    entries,
                    leaderCommit,
                ),
            ),
        )
    }

    private fun decodeAppendEntriesResponse(
        data: ByteArray,
        start: Int,
        end: Int,
    ): PayloadResult {
        if (end - start != 9) return corrupted("Invalid AppendEntries response length")
        val term = readLong(data, start)
        if (term < 0) return corrupted("Invalid AppendEntries response term: $term")
        val success = readBoolean(data[start + 8])
            ?: return corrupted("Invalid success value")
        return PayloadResult.Success(
            RaftRpcMessage.AppendEntriesResult(AppendEntriesResponse(term, success)),
        )
    }

    private fun decodeInstallSnapshot(
        data: ByteArray,
        start: Int,
        end: Int,
    ): PayloadResult {
        if (end - start < MIN_SNAPSHOT_SIZE) return corrupted("Truncated InstallSnapshot payload")
        var cursor = start
        val term = readLong(data, cursor)
        cursor += 8
        val leaderLength = readInt(data, cursor)
        cursor += 4
        if (term < 0) return corrupted("Invalid InstallSnapshot term: $term")
        if (leaderLength < 0) return corrupted("Invalid leader ID length: $leaderLength")
        if (leaderLength.toLong() > end.toLong() - cursor - (MIN_SNAPSHOT_SIZE - 12L)) {
            return corrupted("Invalid InstallSnapshot payload length")
        }
        val leaderEnd = cursor + leaderLength
        val leaderId = decodeString(data, cursor, leaderEnd)
            ?: return corrupted("Leader ID is not valid UTF-8")
        cursor = leaderEnd
        val lastIncludedIndex = readLong(data, cursor)
        cursor += 8
        val lastIncludedTerm = readLong(data, cursor)
        cursor += 8
        val dataLength = readInt(data, cursor)
        cursor += 4
        if (lastIncludedIndex <= 0) {
            return corrupted("Invalid last included index: $lastIncludedIndex")
        }
        if (lastIncludedTerm < 0) {
            return corrupted("Invalid last included term: $lastIncludedTerm")
        }
        if (dataLength < 0) return corrupted("Invalid snapshot data length: $dataLength")
        if (dataLength.toLong() != end.toLong() - cursor) {
            return corrupted("Invalid InstallSnapshot payload length")
        }
        return PayloadResult.Success(
            RaftRpcMessage.InstallSnapshot(
                InstallSnapshotRequest(
                    term,
                    leaderId,
                    SnapshotMetadata(
                        lastIncludedIndex,
                        lastIncludedTerm,
                    ),
                    data.copyOfRange(cursor, end),
                ),
            ),
        )
    }

    private fun decodeInstallSnapshotResponse(
        data: ByteArray,
        start: Int,
        end: Int,
    ): PayloadResult {
        if (end - start != 8) return corrupted("Invalid InstallSnapshot response length")
        val term = readLong(data, start)
        if (term < 0) return corrupted("Invalid InstallSnapshot response term: $term")
        return PayloadResult.Success(
            RaftRpcMessage.InstallSnapshotResult(InstallSnapshotResponse(term)),
        )
    }

    private fun decodeEntry(data: ByteArray, start: Int, end: Int): EntryResult {
        if (end - start < MIN_ENTRY_SIZE) return EntryResult.Corrupted("Truncated log entry")
        val index = readLong(data, start)
        val term = readLong(data, start + 8)
        val commandType = data[start + 16]
        val keyLength = readInt(data, start + 17)
        val valueLength = readInt(data, start + 21)
        if (index <= 0) return EntryResult.Corrupted("Invalid log index: $index")
        if (term < 0) return EntryResult.Corrupted("Invalid log term: $term")
        if (commandType != PUT && commandType != DELETE && commandType != NO_OP &&
            commandType != CONDITIONAL_BATCH && commandType != COLLECT_GARBAGE
        ) {
            return EntryResult.Corrupted("Unknown Raft command type: $commandType")
        }
        if (keyLength < 0) return EntryResult.Corrupted("Invalid key length: $keyLength")
        when (commandType) {
            PUT -> if (valueLength < 0) {
                return EntryResult.Corrupted("PUT command must contain a value")
            }

            DELETE -> if (valueLength != -1) {
                return EntryResult.Corrupted("DELETE command must not contain a value")
            }

            CONDITIONAL_BATCH -> if (valueLength != -1) {
                return EntryResult.Corrupted("CONDITIONAL_BATCH command must not contain a value")
            }
        }
        if (commandType == COLLECT_GARBAGE && (keyLength != Long.SIZE_BYTES || valueLength != -1)) {
            return EntryResult.Corrupted("Invalid COLLECT_GARBAGE command payload")
        }
        if (commandType == NO_OP && (keyLength != 0 || valueLength != -1)) {
            return EntryResult.Corrupted("NO_OP entry must not contain key or value")
        }
        val entrySize = MIN_ENTRY_SIZE.toLong() + keyLength + maxOf(valueLength, 0)
        if (entrySize > end.toLong() - start) {
            return EntryResult.Corrupted("Truncated log entry payload")
        }
        val keyStart = start + MIN_ENTRY_SIZE
        val keyEnd = keyStart + keyLength
        val key = data.copyOfRange(keyStart, keyEnd)
        if (commandType == COLLECT_GARBAGE) {
            val entry = RaftLogEntry.collectGarbage(index, term, readLong(key, 0))
            return EntryResult.Success(entry, entrySize.toInt())
        }
        val payload = when (commandType) {
            PUT -> RaftLogEntryPayload.Command(
                RaftCommand.Put(key, data.copyOfRange(keyEnd, keyEnd + valueLength)),
            )
            DELETE -> RaftLogEntryPayload.Command(RaftCommand.Delete(key))
            CONDITIONAL_BATCH -> try {
                RaftLogEntryPayload.Command(RaftCommand.ConditionalBatch(ConditionalBatchCodec.decode(key)))
            } catch (cause: IllegalArgumentException) {
                return EntryResult.Corrupted("Invalid conditional batch: ${cause.message}")
            }
            else -> RaftLogEntryPayload.NoOp
        }
        return EntryResult.Success(
            RaftLogEntry(index, term, payload),
            entrySize.toInt(),
        )
    }

    private fun decodeString(
        data: ByteArray,
        start: Int,
        end: Int,
    ): String? = try {
        data.decodeToString(start, end, throwOnInvalidSequence = true)
    } catch (_: Exception) {
        null
    }

    private fun requireTerm(term: Long) {
        require(term >= 0) { "Raft term must not be negative" }
    }

    private fun requirePayloadSize(size: Int): Int {
        require(size <= maxPayloadLength) {
            "Raft RPC payload is too large: $size"
        }
        return size
    }

    private fun writeBoolean(buffer: ByteArray, offset: Int, value: Boolean) {
        buffer[offset] = if (value) 1 else 0
    }

    private fun readBoolean(value: Byte): Boolean? = when (value) {
        0.toByte() -> false
        1.toByte() -> true
        else -> null
    }

    private fun writeInt(buffer: ByteArray, offset: Int, value: Int) {
        buffer[offset] = (value ushr 24).toByte()
        buffer[offset + 1] = (value ushr 16).toByte()
        buffer[offset + 2] = (value ushr 8).toByte()
        buffer[offset + 3] = value.toByte()
    }

    private fun readInt(buffer: ByteArray, offset: Int): Int =
        ((buffer[offset].toInt() and 0xff) shl 24) or
            ((buffer[offset + 1].toInt() and 0xff) shl 16) or
            ((buffer[offset + 2].toInt() and 0xff) shl 8) or
            (buffer[offset + 3].toInt() and 0xff)

    private fun writeLong(buffer: ByteArray, offset: Int, value: Long) {
        for (index in 0 until Long.SIZE_BYTES) {
            buffer[offset + index] = (value ushr (56 - index * 8)).toByte()
        }
    }

    private fun readLong(buffer: ByteArray, offset: Int): Long {
        var result = 0L
        for (index in 0 until Long.SIZE_BYTES) {
            result = (result shl 8) or (buffer[offset + index].toLong() and 0xffL)
        }
        return result
    }

    private fun corrupted(reason: String) = PayloadResult.Corrupted(reason)

    private sealed interface PayloadResult {
        data class Success(val message: RaftRpcMessage) : PayloadResult
        data class Corrupted(val reason: String) : PayloadResult
    }

    private sealed interface EntryResult {
        data class Success(
            val entry: RaftLogEntry,
            val bytesRead: Int,
        ) : EntryResult

        data class Corrupted(val reason: String) : EntryResult
    }

    companion object {
        const val DEFAULT_MAX_PAYLOAD_LENGTH: Int = 16 * 1024 * 1024
        private const val HEADER_SIZE = 10
        private const val MIN_ENTRY_SIZE = 25
        private const val MIN_SNAPSHOT_SIZE = 32
        private const val PUT: Byte = 1
        private const val DELETE: Byte = 2
        private const val NO_OP: Byte = 3
        private const val CONDITIONAL_BATCH: Byte = 4
        private const val COLLECT_GARBAGE: Byte = 5
        private const val OUTCOME_SETTLED: Byte = 1
        private const val OUTCOME_DIGEST_MISMATCH: Byte = 2
        private const val OUTCOME_UNKNOWN: Byte = 3
        private val MAGIC = byteArrayOf(
            'F'.code.toByte(),
            'R'.code.toByte(),
            'P'.code.toByte(),
            'C'.code.toByte(),
        )
        private val MESSAGE_TYPES = setOf(
            RaftRpcMessageType.INSTALL_SNAPSHOT_CHUNK,
            RaftRpcMessageType.INSTALL_SNAPSHOT_CHUNK_RESPONSE,
            RaftRpcMessageType.REQUEST_VOTE_REQUEST,
            RaftRpcMessageType.REQUEST_VOTE_RESPONSE,
            RaftRpcMessageType.APPEND_ENTRIES_REQUEST,
            RaftRpcMessageType.APPEND_ENTRIES_RESPONSE,
            RaftRpcMessageType.INSTALL_SNAPSHOT_REQUEST,
            RaftRpcMessageType.INSTALL_SNAPSHOT_RESPONSE,
            RaftRpcMessageType.TIMEOUT_NOW_REQUEST,
            RaftRpcMessageType.TIMEOUT_NOW_RESPONSE,
            RaftRpcMessageType.FORWARD_PROPOSAL_REQUEST,
            RaftRpcMessageType.FORWARD_PROPOSAL_RESPONSE,
            RaftRpcMessageType.FORWARD_PARTICIPANT_PROPOSAL_REQUEST,
            RaftRpcMessageType.FORWARD_PARTICIPANT_PROPOSAL_RESPONSE,
        )
    }
}
