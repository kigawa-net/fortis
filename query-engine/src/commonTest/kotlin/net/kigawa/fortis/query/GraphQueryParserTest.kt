package net.kigawa.fortis.query

import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertTrue
import net.kigawa.fortis.graph.engine.GraphId
import net.kigawa.fortis.kv.engine.KeyRef
import net.kigawa.fortis.kv.engine.NamespaceId

class GraphQueryParserTest {
    @Test
    fun walkParsesAllClausesInAnyOrderAndIgnoresKeywordCase() {
        val plan = assertIs<QueryPlan.Walk>(
            GraphQueryParser.parse(
                """
                graph 1
                walk from key ns 7 "a/b"
                  LIMIT 10
                  Type "follows"
                  direction BOTH
                  maxdepth 3
                """.trimIndent(),
            ),
        )
        assertEquals(GraphId(1L), plan.graph)
        assertEquals(KeyRef(NamespaceId(7L), "a/b".encodeToByteArray()), plan.start)
        assertEquals(
            TraversalOptions(direction = Direction.BOTH, type = "follows", maxDepth = 3),
            plan.options,
        )
        assertEquals(10, plan.limit)
    }

    @Test
    fun pathParsesWithDefaultsAndExplicitNamespace() {
        val plan = assertIs<QueryPlan.Path>(
            GraphQueryParser.parse("GRAPH 2 PATH FROM KEY \"a\" TO KEY NS 3 \"b\""),
        )
        assertEquals(GraphId(2L), plan.graph)
        assertEquals(KeyRef(NamespaceId(0L), "a".encodeToByteArray()), plan.from)
        assertEquals(KeyRef(NamespaceId(3L), "b".encodeToByteArray()), plan.to)
        assertEquals(TraversalOptions(), plan.options)
    }

    @Test
    fun stringEscapesDecodeIntoKeyBytes() {
        val plan = assertIs<QueryPlan.Walk>(
            GraphQueryParser.parse("""GRAPH 1 WALK FROM KEY "a\"b\\c\nd\t\u0041""""),
        )
        assertContentEquals("a\"b\\c\nd\tA".encodeToByteArray(), plan.start.key)
    }

    @Test
    fun syntaxErrorsReportPosition() {
        val cases = listOf(
            "WALK FROM KEY \"a\"" to "expected GRAPH",
            "GRAPH 1 EXPLORE FROM KEY \"a\"" to "expected WALK or PATH",
            "GRAPH 1 WALK KEY \"a\"" to "expected FROM",
            "GRAPH 1 PATH FROM KEY \"a\"" to "expected TO",
            "GRAPH 1 PATH FROM KEY \"a\" TO KEY \"b\" LIMIT 1" to "LIMIT is only valid for WALK",
            "GRAPH 1 WALK FROM KEY \"a\" DIRECTION SIDEWAYS" to "unknown direction",
            "GRAPH 1 WALK FROM KEY \"a\" TYPE \"t\" TYPE \"u\"" to "duplicate clause",
            "GRAPH 1 WALK FROM KEY \"a\" ORDER BY x" to "unknown clause",
            "GRAPH 1 WALK FROM KEY \"a\" LIMIT 0" to "LIMIT must be",
            "GRAPH 1 WALK FROM KEY \"a\" MAXDEPTH -1" to "expected MAXDEPTH",
            "GRAPH 1 WALK FROM KEY \"unterminated" to "unterminated string",
            "GRAPH 1 WALK FROM KEY \"bad\\q\"" to "unknown escape",
            "GRAPH 1 WALK FROM KEY \"\\u00G1\"" to "invalid \\u escape",
            "GRAPH 1 WALK FROM KEY NS \"a\"" to "expected namespace ID",
            "GRAPH x WALK FROM KEY \"a\"" to "expected graph ID",
            "GRAPH 1 WALK FROM KEY \"a\" ATTR BOGUS" to "unknown attribute predicate",
            "GRAPH 1 WALK FROM KEY \"a\" ATTR EQ" to "expected string literal",
            "GRAPH 1 WALK FROM KEY \"a\" ATTR EXISTS ATTR EQ \"x\"" to "duplicate clause",
            "GRAPH 1 WALK FROM KEY \"a\" WEIGHTED" to "WEIGHTED is only valid for PATH",
            "GRAPH 1 PATH FROM KEY \"a\" TO KEY \"b\" WEIGHTED WEIGHTED" to "duplicate clause",
            "GRAPH 1 WALK FROM KEY \"\\xG1\"" to "invalid \\x escape",
            "GRAPH 1 WALK FROM KEY \"\\x1" to "incomplete \\x escape",
            "GRAPH 1 WALK FROM KEY \"a\" TYPE \"\\x41\"" to "\\x escape is only valid for KEY and ATTR EQ",
        )
        for ((text, expected) in cases) {
            val failure = assertFailsWith<QuerySyntaxException>(text) { GraphQueryParser.parse(text) }
            assertTrue(failure.message!!.contains(expected), "for '$text': ${failure.message}")
            assertTrue(failure.position >= 0)
        }
    }

    @Test
    fun errorPositionPointsAtTheOffendingToken() {
        val text = "GRAPH 1 WALK FROM KEY \"a\" BOGUS"
        val failure = assertFailsWith<QuerySyntaxException> { GraphQueryParser.parse(text) }
        assertEquals(text.indexOf("BOGUS"), failure.position)
    }

    @Test
    fun attributeClauseParsesExistsAndEquals() {
        val exists = assertIs<QueryPlan.Walk>(
            GraphQueryParser.parse("GRAPH 1 WALK FROM KEY \"a\" ATTR EXISTS"),
        )
        assertEquals(AttributePredicate.Exists, exists.attribute)

        val equals = assertIs<QueryPlan.Path>(
            GraphQueryParser.parse("GRAPH 1 PATH FROM KEY \"a\" TO KEY \"b\" ATTR EQ \"gold\""),
        )
        assertEquals(AttributePredicate.Equals("gold".encodeToByteArray()), equals.attribute)
        assertEquals(
            AttributePredicate.Equals("gold".encodeToByteArray()),
            AttributePredicate.Equals("gold".encodeToByteArray()),
        )
    }

    @Test
    fun weightedClauseParsesOnlyForPath() {
        val weighted = assertIs<QueryPlan.Path>(
            GraphQueryParser.parse("GRAPH 1 PATH FROM KEY \"a\" TO KEY \"b\" WEIGHTED"),
        )
        assertTrue(weighted.weighted)
        val plain = assertIs<QueryPlan.Path>(
            GraphQueryParser.parse("GRAPH 1 PATH FROM KEY \"a\" TO KEY \"b\""),
        )
        assertFalse(plain.weighted)
    }

    @Test
    fun hexEscapesProduceArbitraryKeyAndAttributeBytes() {
        val plan = assertIs<QueryPlan.Walk>(
            GraphQueryParser.parse("GRAPH 1 WALK FROM KEY NS 7 \"a\\x00\\xffb\" ATTR EQ \"\\xde\\xad\""),
        )
        assertContentEquals(
            byteArrayOf('a'.code.toByte(), 0x00, 0xff.toByte(), 'b'.code.toByte()),
            plan.start.key,
        )
        assertEquals(
            AttributePredicate.Equals(byteArrayOf(0xde.toByte(), 0xad.toByte())),
            plan.attribute,
        )

        // 文字と混在しても UTF-8 バイト列 + 生バイトになる
        val mixed = assertIs<QueryPlan.Walk>(
            GraphQueryParser.parse("GRAPH 1 WALK FROM KEY \"あ\\x01い\""),
        )
        assertContentEquals(
            "あ".encodeToByteArray() + byteArrayOf(0x01) + "い".encodeToByteArray(),
            mixed.start.key,
        )
    }

    @Test
    fun planRejectsNonPositiveLimit() {
        assertFailsWith<IllegalArgumentException> {
            QueryPlan.Walk(GraphId(1L), KeyRef(NamespaceId(0L), byteArrayOf(1)), limit = 0)
        }
    }
}
