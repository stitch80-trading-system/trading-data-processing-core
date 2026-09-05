package com.stitch80.processing.kafka

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

/**
 * The HTF veto in IndicatorProcessor reads higher-timeframe state from the task-local
 * state store. That only works when all kline topics of the same symbol (one topic per
 * interval, keyed by symbol) have identical partition counts, so that a symbol's records
 * land on the same partition NUMBER — and therefore the same Streams task — across topics.
 *
 * These tests pin down the grouping rule: topics are grouped by name minus the trailing
 * ".<interval>" segment; counts must be equal within a group. Differences ACROSS groups
 * (e.g. Binance vs Hyperliquid) are fine.
 */
class CopartitionValidatorTest {

    private val patterns = listOf("raw.binance.klines.*", "raw.hyperliquid.klines.*")

    @Test
    fun `equal partition counts within a symbol group produce no violations`() {
        val topics = mapOf(
            "raw.binance.klines.btcusdt.1h" to 3,
            "raw.binance.klines.btcusdt.4h" to 3,
            "raw.binance.klines.btcusdt.1d" to 3,
        )
        assertThat(CopartitionValidator.findViolations(topics, patterns)).isEmpty()
    }

    @Test
    fun `mismatched partition count within a symbol group is reported with topic details`() {
        val topics = mapOf(
            "raw.binance.klines.btcusdt.1h" to 3,
            "raw.binance.klines.btcusdt.4h" to 1,
            "raw.binance.klines.btcusdt.1d" to 3,
        )
        val violations = CopartitionValidator.findViolations(topics, patterns)
        assertThat(violations).hasSize(1)
        assertThat(violations.first())
            .contains("raw.binance.klines.btcusdt")
            .contains("raw.binance.klines.btcusdt.4h=1")
            .contains("raw.binance.klines.btcusdt.1h=3")
    }

    @Test
    fun `topics not matching any pattern are ignored`() {
        val topics = mapOf(
            "enriched.klines" to 5,
            "signals" to 1,
            "raw.coingecko.markets" to 2,
        )
        assertThat(CopartitionValidator.findViolations(topics, patterns)).isEmpty()
    }

    @Test
    fun `different counts across exchanges or symbols are not violations`() {
        // Co-partitioning is per symbol group: BTCUSDT topics never need to align
        // with Hyperliquid BTC topics — different keys, no shared state.
        val topics = mapOf(
            "raw.binance.klines.btcusdt.1h" to 3,
            "raw.binance.klines.btcusdt.4h" to 3,
            "raw.hyperliquid.klines.btc.1h" to 1,
            "raw.hyperliquid.klines.btc.4h" to 1,
        )
        assertThat(CopartitionValidator.findViolations(topics, patterns)).isEmpty()
    }

    @Test
    fun `single-topic group passes trivially`() {
        val topics = mapOf("raw.binance.klines.btcusdt.1h" to 3)
        assertThat(CopartitionValidator.findViolations(topics, patterns)).isEmpty()
    }

    @Test
    fun `each broken symbol group yields exactly one violation`() {
        val topics = mapOf(
            "raw.binance.klines.btcusdt.1h" to 3,
            "raw.binance.klines.btcusdt.4h" to 1,
            "raw.binance.klines.ethusdt.1h" to 3,
            "raw.binance.klines.ethusdt.4h" to 3,
            "raw.hyperliquid.klines.btc.1h" to 3,
            "raw.hyperliquid.klines.btc.4h" to 6,
        )
        val violations = CopartitionValidator.findViolations(topics, patterns)
        assertThat(violations).hasSize(2)
        assertThat(violations.joinToString())
            .contains("raw.binance.klines.btcusdt")
            .contains("raw.hyperliquid.klines.btc")
            .doesNotContain("ethusdt")
    }
}
