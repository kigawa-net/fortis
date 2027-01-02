package net.kigawa.fortis.raft.sharding

import net.kigawa.fortis.io.fs.FortisFile
import net.kigawa.fortis.io.fs.FsPath

/**
 * Node ID とレンジ ID を永続ストレージのパスに組み込み、同一 Node 上の
 * 複数 Raft グループがログ・永続状態・スナップショットを衝突なく保持できるようにする。
 *
 * 配置は `root/nodes/{nodeId}/ranges/{rangeId}/...`。
 * nodeId・rangeId は単一のパス要素として安全な文字列でなければならない。
 */
class RaftStorageNamespace(
    val root: FsPath,
    val nodeId: String,
) {
    init {
        requirePathSegment(nodeId, "nodeId")
    }

    /** この Node の永続ファイルを置くディレクトリ。 */
    val nodeDirectory: FsPath = root.withNames("nodes", nodeId)

    /** 指定レンジ専用の永続ファイル配置を返す。 */
    fun range(rangeId: String): GroupStorageNamespace {
        requirePathSegment(rangeId, "rangeId")
        return GroupStorageNamespace(this, rangeId)
    }
}

/**
 * 単一レンジ（Raft グループ）の永続ファイル配置。
 * グループごとに独立したログ・永続状態・スナップショットのパスを提供する。
 */
class GroupStorageNamespace internal constructor(
    val namespace: RaftStorageNamespace,
    val rangeId: String,
) {
    /** このレンジの永続ファイルを置くディレクトリ。 */
    val directory: FsPath = namespace.nodeDirectory.withNames("ranges", rangeId)

    /** Raft ログのファイル。 */
    val log: FortisFile = directory.withFile(LOG_FILE)

    /** term・vote を保存する永続状態のファイル。 */
    val state: FortisFile = directory.withFile(STATE_FILE)

    /** スナップショットのファイル。 */
    val snapshot: FortisFile = directory.withFile(SNAPSHOT_FILE)

    /** 永続 MVCC エンジン（base + tail）のディレクトリ。 */
    val mvccDirectory: FsPath = directory.withNames(MVCC_DIRECTORY)

    /** 永続 MVCC エンジンの base ファイル。 */
    val mvccBase: FortisFile = mvccDirectory.withFile(MVCC_BASE_FILE)

    /** 永続 MVCC エンジンの tail ファイル。 */
    val mvccTail: FortisFile = mvccDirectory.withFile(MVCC_TAIL_FILE)

    override fun equals(other: Any?): Boolean =
        other is GroupStorageNamespace && namespace.root == other.namespace.root &&
            namespace.nodeId == other.namespace.nodeId && rangeId == other.rangeId

    override fun hashCode(): Int {
        var result = namespace.root.hashCode()
        result = 31 * result + namespace.nodeId.hashCode()
        result = 31 * result + rangeId.hashCode()
        return result
    }

    override fun toString(): String =
        "GroupStorageNamespace(nodeId='${namespace.nodeId}', rangeId='$rangeId')"

    companion object {
        const val LOG_FILE = "raft.log"
        const val STATE_FILE = "raft.state"
        const val SNAPSHOT_FILE = "raft.snapshot"
        const val MVCC_DIRECTORY = "mvcc"
        const val MVCC_BASE_FILE = "base"
        const val MVCC_TAIL_FILE = "tail"
    }
}

/** パス要素として `/`・`\` や `.`/`..` を含む値を拒否する。 */
internal fun requirePathSegment(value: String, name: String) {
    require(value.isNotEmpty()) { "$name must not be empty" }
    require(value != "." && value != "..") { "$name must be a single path segment" }
    require('/' !in value && '\\' !in value && '\u0000' !in value) {
        "$name must not contain path separators"
    }
}

private fun FsPath.withNames(vararg names: String): FsPath =
    copy(elements = elements + names.map { FsPath.Element.Name(it) })

private fun FsPath.withFile(name: String): FortisFile =
    copy(elements = elements + FsPath.Element.Name(name)).toFile()
