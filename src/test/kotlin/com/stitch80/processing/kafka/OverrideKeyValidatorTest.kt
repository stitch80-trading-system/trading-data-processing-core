package com.stitch80.processing.kafka

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

class OverrideKeyValidatorTest {

    private val topics = listOf(
        "raw.hyperliquid.klines.xyz_gold.1d",
        "raw.hyperliquid.klines.xyz_gold.4h",
        "raw.hyperliquid.klines.btc.1d",
        "raw.binance.klines.btcusdt.4h",
        "hist.hyperliquid.klines.xyz_nvda.1d"
    )

    @Test
    fun `prefixed HIP-3 key matches its sanitized topic`() {
        val warnings = OverrideKeyValidator.findUnmatchableKeys(setOf("XYZ:GOLD:1d"), topics)
        assertThat(warnings).isEmpty()
    }

    @Test
    fun `unprefixed key for a prefixed symbol is flagged as dead`() {
        val warnings = OverrideKeyValidator.findUnmatchableKeys(setOf("GOLD:1d"), topics)
        assertThat(warnings).hasSize(1)
        assertThat(warnings.single()).contains("'GOLD:1d'").contains(".gold.1d")
    }

    @Test
    fun `key matching only a backtest topic is not flagged`() {
        val warnings = OverrideKeyValidator.findUnmatchableKeys(setOf("XYZ:NVDA:1d"), topics)
        assertThat(warnings).isEmpty()
    }

    @Test
    fun `plain interval keys are never flagged`() {
        val warnings = OverrideKeyValidator.findUnmatchableKeys(setOf("1h", "4h", "1d"), topics)
        assertThat(warnings).isEmpty()
    }

    @Test
    fun `binance composite key resolves against binance topic`() {
        val warnings = OverrideKeyValidator.findUnmatchableKeys(setOf("BTCUSDT:4h"), topics)
        assertThat(warnings).isEmpty()
    }

    @Test
    fun `wrong interval for an existing symbol is flagged`() {
        val warnings = OverrideKeyValidator.findUnmatchableKeys(setOf("XYZ:GOLD:1h"), topics)
        assertThat(warnings).hasSize(1)
        assertThat(warnings.single()).contains(".xyz_gold.1h")
    }

    @Test
    fun `composite key without interval suffix is flagged as malformed`() {
        val warnings = OverrideKeyValidator.findUnmatchableKeys(setOf("XYZ:GOLD"), topics)
        assertThat(warnings).hasSize(1)
        assertThat(warnings.single()).contains("no interval suffix")
    }

    @Test
    fun `monthly interval is a valid suffix`() {
        val warnings = OverrideKeyValidator.findUnmatchableKeys(
            setOf("XYZ:GOLD:1M"),
            listOf("raw.hyperliquid.klines.xyz_gold.1M")
        )
        assertThat(warnings).isEmpty()
    }

    @Test
    fun `wrong-case key is flagged even though its lowercased form matches a topic`() {
        val warnings = OverrideKeyValidator.findUnmatchableKeys(setOf("btcusdt:4h"), topics)
        assertThat(warnings).hasSize(1)
        assertThat(warnings.single())
            .contains("'btcusdt:4h'")
            .contains("does not match the wire symbol")
            .contains("raw.binance.klines.btcusdt.4h")
            .contains("use \"BTCUSDT:4h\"")
    }

    @Test
    fun `separator-mangled HIP-3 key using underscore instead of colon is flagged`() {
        val warnings = OverrideKeyValidator.findUnmatchableKeys(setOf("XYZ_GOLD:1d"), topics)
        assertThat(warnings).hasSize(1)
        assertThat(warnings.single())
            .contains("'XYZ_GOLD:1d'")
            .contains("does not match the wire symbol")
            .contains("raw.hyperliquid.klines.xyz_gold.1d")
            .contains("use \"XYZ:GOLD:1d\"")
    }
}
