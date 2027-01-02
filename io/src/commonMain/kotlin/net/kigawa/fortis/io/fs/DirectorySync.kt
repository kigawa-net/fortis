package net.kigawa.fortis.io.fs

import kotlinx.coroutines.CancellationException

/**
 * ディレクトリエントリの永続化 (`syncDirectory`) がこの実行環境で利用できるかを起動時に検証する。
 *
 * JVM のディレクトリ flush は JDK / OS 依存であり、非対応環境では `syncDirectory` が失敗する。
 * 書き込みを始める前に 1 回呼び、非対応なら [FsException] で fail closed にする（暗黙に省略しない）。
 * [FortisFile] は既存のディレクトリを指すこと。
 */
suspend fun FortisFile.verifyDirectorySyncSupport() {
    try {
        syncDirectory()
    } catch (failure: CancellationException) {
        throw failure
    } catch (failure: Exception) {
        throw FsException("Directory sync is not supported for ${path}: ${failure.message}", failure)
    }
}
