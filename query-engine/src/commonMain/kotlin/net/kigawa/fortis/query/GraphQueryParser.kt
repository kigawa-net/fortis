package net.kigawa.fortis.query

import net.kigawa.fortis.graph.engine.GraphId
import net.kigawa.fortis.kv.engine.KeyRef
import net.kigawa.fortis.kv.engine.NamespaceId

/**
 * 宣言的クエリ言語のパーサ（構文は docs/query-language.md）。
 *
 * - キーワードは大文字小文字を区別しない
 * - 文字列リテラルと Key の中身は区別する（UTF-8）。KEY と ATTR EQ では `\xNN` で任意の 1 バイトを書ける
 * - 節（DIRECTION / TYPE / MAXDEPTH / LIMIT / ATTR / WEIGHTED）は任意の順で書けるが、同じ節は 1 回だけ
 */
object GraphQueryParser {
    /** [text] を解析してプランを返す。誤りは [QuerySyntaxException]。 */
    fun parse(text: String): QueryPlan = Parser(text).parse()
}

private class Parser(private val text: String) {
    private var offset = 0

    fun parse(): QueryPlan {
        expectKeyword("GRAPH")
        val graph = GraphId(readInteger("graph ID"))
        val statementPos = peekPosition()
        val statement = readWord("statement (WALK or PATH)")
        val isWalk = when (statement.uppercase()) {
            "WALK" -> true
            "PATH" -> false
            else -> throw QuerySyntaxException("expected WALK or PATH but got '$statement'", statementPos)
        }
        expectKeyword("FROM")
        val start = parseKeyRef()
        val goal = if (isWalk) {
            null
        } else {
            expectKeyword("TO")
            parseKeyRef()
        }

        var direction = Direction.OUTBOUND
        var type: String? = null
        var maxDepth: Int? = null
        var limit: Int? = null
        var attribute: AttributePredicate? = null
        var weighted = false
        val seen = mutableSetOf<String>()
        while (true) {
            skipWhitespace()
            if (offset >= text.length) break
            val clausePos = offset
            val clause = readWord("clause or end of query").uppercase()
            if (!seen.add(clause)) {
                throw QuerySyntaxException("duplicate clause: $clause", clausePos)
            }
            when (clause) {
                "DIRECTION" -> {
                    val valuePos = peekPosition()
                    direction = when (val value = readWord("direction").uppercase()) {
                        "OUTBOUND" -> Direction.OUTBOUND
                        "INBOUND" -> Direction.INBOUND
                        "BOTH" -> Direction.BOTH
                        else -> throw QuerySyntaxException("unknown direction: $value", valuePos)
                    }
                }
                "TYPE" -> type = readString()
                "MAXDEPTH" -> maxDepth = readBoundedInt("MAXDEPTH", allowZero = true)
                "LIMIT" -> {
                    if (!isWalk) {
                        throw QuerySyntaxException("LIMIT is only valid for WALK", clausePos)
                    }
                    limit = readBoundedInt("LIMIT", allowZero = false)
                }
                "ATTR" -> {
                    val predicatePos = peekPosition()
                    attribute = when (val predicate = readWord("attribute predicate").uppercase()) {
                        "EXISTS" -> AttributePredicate.Exists
                        "EQ" -> AttributePredicate.Equals(readBytes())
                        else -> throw QuerySyntaxException("unknown attribute predicate: $predicate", predicatePos)
                    }
                }
                "WEIGHTED" -> {
                    if (isWalk) {
                        throw QuerySyntaxException("WEIGHTED is only valid for PATH", clausePos)
                    }
                    weighted = true
                }
                else -> throw QuerySyntaxException("unknown clause: $clause", clausePos)
            }
        }
        val options = TraversalOptions(direction = direction, type = type, maxDepth = maxDepth)
        return if (isWalk) {
            QueryPlan.Walk(graph, start, options, limit, attribute)
        } else {
            QueryPlan.Path(graph, start, checkNotNull(goal), options, attribute, weighted)
        }
    }

    private fun parseKeyRef(): KeyRef {
        expectKeyword("KEY")
        skipWhitespace()
        var namespace = 0L
        if (offset < text.length && text[offset] != '"') {
            expectKeyword("NS")
            namespace = readInteger("namespace ID")
        }
        return KeyRef(NamespaceId(namespace), readBytes())
    }

    private fun expectKeyword(keyword: String) {
        val pos = peekPosition()
        val word = readWord(keyword)
        if (!word.equals(keyword, ignoreCase = true)) {
            throw QuerySyntaxException("expected $keyword but got '$word'", pos)
        }
    }

    /** 次の単語までの位置（空白を読み飛ばした後のオフセット）。 */
    private fun peekPosition(): Int {
        skipWhitespace()
        return offset
    }

    /** 英数字と `_` からなる単語を読む。 */
    private fun readWord(what: String): String {
        skipWhitespace()
        val start = offset
        while (offset < text.length && isWordChar(text[offset])) offset++
        if (offset == start) {
            throw QuerySyntaxException("expected $what", start)
        }
        return text.substring(start, offset)
    }

    private fun readInteger(what: String): Long {
        skipWhitespace()
        val start = offset
        while (offset < text.length && text[offset] in '0'..'9') offset++
        if (offset == start) {
            throw QuerySyntaxException("expected $what", start)
        }
        return text.substring(start, offset).toLongOrNull()
            ?: throw QuerySyntaxException("$what is out of range", start)
    }

    private fun readBoundedInt(name: String, allowZero: Boolean): Int {
        val pos = peekPosition()
        val value = readInteger(name)
        val minimum = if (allowZero) 0L else 1L
        if (value < minimum || value > Int.MAX_VALUE) {
            val range = if (allowZero) "0..${Int.MAX_VALUE}" else "1..${Int.MAX_VALUE}"
            throw QuerySyntaxException("$name must be in $range", pos)
        }
        return value.toInt()
    }

    /** ダブルクォート文字列（TYPE 用）。エスケープは `\" \\ \n \r \t \uXXXX`（`\xNN` は不可）。 */
    private fun readString(): String {
        skipWhitespace()
        val start = requireQuoteStart()
        val result = StringBuilder()
        while (true) {
            if (offset >= text.length) {
                throw QuerySyntaxException("unterminated string literal", start)
            }
            val char = text[offset++]
            when (char) {
                '"' -> return result.toString()
                '\\' -> readEscape(offset - 1, allowByteEscape = false, onChar = { result.append(it) }, onByte = { })
                else -> {
                    if (char < ' ') {
                        throw QuerySyntaxException("control character in string literal", offset - 1)
                    }
                    result.append(char)
                }
            }
        }
    }

    /**
     * ダブルクォートのバイトリテラル（KEY と ATTR EQ 用）。
     * 通常文字・文字エスケープは UTF-8 バイト列に、`\xNN` はそのまま 1 バイトになる。
     */
    private fun readBytes(): ByteArray {
        skipWhitespace()
        val start = requireQuoteStart()
        val bytes = ArrayList<Byte>()
        val chars = StringBuilder()
        fun flushChars() {
            if (chars.isNotEmpty()) {
                for (byte in chars.toString().encodeToByteArray()) bytes.add(byte)
                chars.clear()
            }
        }
        while (true) {
            if (offset >= text.length) {
                throw QuerySyntaxException("unterminated string literal", start)
            }
            val char = text[offset++]
            when (char) {
                '"' -> {
                    flushChars()
                    return bytes.toByteArray()
                }
                '\\' -> readEscape(
                    escapePos = offset - 1,
                    allowByteEscape = true,
                    onChar = { chars.append(it) },
                    onByte = {
                        flushChars()
                        bytes.add(it)
                    },
                )
                else -> {
                    if (char < ' ') {
                        throw QuerySyntaxException("control character in string literal", offset - 1)
                    }
                    chars.append(char)
                }
            }
        }
    }

    /** 開きダブルクォートを消費して、その位置を返す。 */
    private fun requireQuoteStart(): Int {
        val start = offset
        if (offset >= text.length || text[offset] != '"') {
            throw QuerySyntaxException("expected string literal", start)
        }
        offset++
        return start
    }

    /**
     * バックスラッシュの後のエスケープを読む。文字になるエスケープは [onChar]、
     * `\xNN` は [onByte] へ渡す（[allowByteEscape] が false なら拒否）。
     */
    private fun readEscape(
        escapePos: Int,
        allowByteEscape: Boolean,
        onChar: (Char) -> Unit,
        onByte: (Byte) -> Unit,
    ) {
        if (offset >= text.length) {
            throw QuerySyntaxException("unterminated escape sequence", escapePos)
        }
        when (val escape = text[offset++]) {
            '"' -> onChar('"')
            '\\' -> onChar('\\')
            'n' -> onChar('\n')
            'r' -> onChar('\r')
            't' -> onChar('\t')
            'u' -> {
                if (offset + 4 > text.length) {
                    throw QuerySyntaxException("incomplete \\u escape", escapePos)
                }
                var code = 0
                repeat(4) {
                    val digit = text[offset++].digitToIntOrNull(16)
                        ?: throw QuerySyntaxException("invalid \\u escape", escapePos)
                    code = code * 16 + digit
                }
                onChar(code.toChar())
            }
            'x' -> {
                if (!allowByteEscape) {
                    throw QuerySyntaxException("\\x escape is only valid for KEY and ATTR EQ", escapePos)
                }
                if (offset + 2 > text.length) {
                    throw QuerySyntaxException("incomplete \\x escape", escapePos)
                }
                var value = 0
                repeat(2) {
                    val digit = text[offset++].digitToIntOrNull(16)
                        ?: throw QuerySyntaxException("invalid \\x escape", escapePos)
                    value = value * 16 + digit
                }
                onByte(value.toByte())
            }
            else -> throw QuerySyntaxException("unknown escape: \\$escape", escapePos)
        }
    }

    private fun skipWhitespace() {
        while (offset < text.length && text[offset].isWhitespace()) offset++
    }

    private fun isWordChar(char: Char): Boolean =
        char.isLetterOrDigit() || char == '_'
}
