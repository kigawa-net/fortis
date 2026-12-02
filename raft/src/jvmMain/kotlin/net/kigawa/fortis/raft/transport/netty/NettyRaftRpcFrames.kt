package net.kigawa.fortis.raft.transport.netty

import io.netty.buffer.ByteBuf
import io.netty.channel.ChannelHandlerContext
import io.netty.channel.ChannelInboundHandlerAdapter
import io.netty.channel.socket.ChannelInputShutdownReadComplete
import java.io.ByteArrayOutputStream
import net.kigawa.fortis.raft.transport.RaftTransportException
import net.kigawa.fortis.raft.transport.codec.RaftRpcCodec
import net.kigawa.fortis.raft.transport.codec.RaftRpcDecodeResult

/**
 * QUIC ストリームから 1 フレームを蓄積し、[validate] が許可したものだけを [onFrame] に渡す。
 * 不正なフレームは [onFailure] に原因を渡して接続を閉じる。
 */
internal abstract class NettyFrameHandler(
    private val maximumFrameSize: Long,
    private val validate: (ByteArray) -> String?,
    private val failureFactory: (String) -> Throwable = ::RaftTransportException,
) : ChannelInboundHandlerAdapter() {
    private val buffer = ByteArrayOutputStream()
    private var failed = false
    private var delivered = false

    final override fun channelRead(context: ChannelHandlerContext, message: Any) {
        val bytes = message as ByteBuf
        try {
            if (failed || delivered) return
            if (buffer.size().toLong() + bytes.readableBytes() > maximumFrameSize) {
                fail(context, "RPC frame is too large")
                return
            }
            val chunk = ByteArray(bytes.readableBytes())
            bytes.readBytes(chunk)
            buffer.write(chunk)
        } finally {
            bytes.release()
        }
    }

    final override fun userEventTriggered(context: ChannelHandlerContext, event: Any) {
        if (event == ChannelInputShutdownReadComplete.INSTANCE) {
            finish(context)
            return
        }
        context.fireUserEventTriggered(event)
    }

    final override fun exceptionCaught(context: ChannelHandlerContext, cause: Throwable) {
        if (!failed) {
            failed = true
            onFailure(cause)
        }
        context.close()
    }

    final override fun channelInactive(context: ChannelHandlerContext) {
        finish(context)
        context.fireChannelInactive()
    }

    protected abstract fun onFrame(context: ChannelHandlerContext, frame: ByteArray)

    protected abstract fun onFailure(cause: Throwable)

    private fun finish(context: ChannelHandlerContext) {
        if (failed || delivered) return
        val frame = buffer.toByteArray()
        when (val problem = validate(frame)) {
            null -> deliver(context, frame)
            else -> fail(context, problem)
        }
    }

    private fun deliver(context: ChannelHandlerContext, frame: ByteArray) {
        delivered = true
        try {
            onFrame(context, frame)
        } catch (cause: Throwable) {
            failed = true
            onFailure(cause)
            context.close()
        }
    }

    private fun fail(context: ChannelHandlerContext, message: String) {
        if (failed) return
        failed = true
        onFailure(failureFactory(message))
        context.close()
    }
}

/** Raft peer RPC 用。単一グループとグループ付きフレームを [RaftRpcCodec] で検証する。 */
internal abstract class NettyRaftRpcFrameHandler(
    private val codec: RaftRpcCodec,
) : NettyFrameHandler(
    codec.headerSize.toLong() + codec.maxPayloadLength.toLong(),
    { frame -> raftFrameProblem(codec, frame) },
)

private fun raftFrameProblem(codec: RaftRpcCodec, frame: ByteArray): String? {
    if (codec.isGroupFrame(frame)) {
        return try {
            codec.decodeGroup(frame)
            null
        } catch (cause: RaftTransportException) {
            cause.message ?: "Corrupted Raft group RPC frame"
        }
    }
    return when (val result = codec.decode(frame)) {
        is RaftRpcDecodeResult.Success ->
            if (result.bytesRead != frame.size) "Unexpected trailing bytes in Raft RPC frame" else null

        RaftRpcDecodeResult.Incomplete -> "Incomplete Raft RPC frame"
        is RaftRpcDecodeResult.Corrupted -> "Corrupted Raft RPC frame: ${result.reason}"
    }
}
