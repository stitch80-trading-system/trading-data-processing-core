package com.stitch80.processing.config

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

/**
 * Verifies HTF veto config resolution for all override keys.
 * Catches bugs where HOCON merge chains produce unexpected values.
 */
class HtfVetoConfigTest {

    private val config = AppConfig.load()

    @Test
    fun `default signal config has htf-veto disabled`() {
        val cfg = config.signal.htfVeto
        assertThat(cfg.enabled).isFalse()
        assertThat(cfg.higherInterval).isEmpty()
        assertThat(cfg.sellHtfStochKMax).isEqualTo(80.0)
        assertThat(cfg.sellHtfRsiMax).isEqualTo(100.0)
    }

    @Test
    fun `1h override has htf-veto enabled with 4h`() {
        val cfg = config.signalConfigFor("ANYUSDT", "1h")
        assertThat(cfg.htfVeto.enabled).isTrue()
        assertThat(cfg.htfVeto.higherInterval).isEqualTo("4h")
        assertThat(cfg.htfVeto.sellHtfStochKMax).isEqualTo(80.0)
        assertThat(cfg.htfVeto.sellHtfRsiMax).isEqualTo(100.0)
        assertThat(cfg.htfVeto.buyHtfRsiMin).isEqualTo(35.0)
        assertThat(cfg.htfVeto.buyHtfRsiMax).isEqualTo(55.0)
    }

    @Test
    fun `4h override has htf-veto enabled with 1d`() {
        val cfg = config.signalConfigFor("ANYUSDT", "4h")
        assertThat(cfg.htfVeto.enabled).isTrue()
        assertThat(cfg.htfVeto.higherInterval).isEqualTo("1d")
        assertThat(cfg.htfVeto.buyHtfRsiMin).isEqualTo(30.0)
        assertThat(cfg.htfVeto.buyHtfRsiMax).isEqualTo(100.0)
        assertThat(cfg.htfVeto.sellHtfStochKMax).isEqualTo(100.0)
        assertThat(cfg.htfVeto.sellHtfRsiMax).isEqualTo(55.0)
    }

    @Test
    fun `SOLUSDT 1h inherits htf-veto from 1h override`() {
        val cfg = config.signalConfigFor("SOLUSDT", "1h")
        assertThat(cfg.htfVeto.enabled)
            .describedAs("SOLUSDT:1h should inherit htfVeto.enabled=true from '1h' override")
            .isTrue()
        assertThat(cfg.htfVeto.higherInterval).isEqualTo("4h")
        assertThat(cfg.htfVeto.sellHtfStochKMax).isEqualTo(80.0)
        assertThat(cfg.htfVeto.sellHtfRsiMax).isEqualTo(100.0)
        // Verify SOLUSDT:1h specific overrides are also present
        assertThat(cfg.stochTrigger.buyKMax).isEqualTo(20.0)
        assertThat(cfg.stochTrigger.sellKMin).isEqualTo(80.0)
    }

    @Test
    fun `SOLUSDT 4h inherits htf-veto from 4h override`() {
        val cfg = config.signalConfigFor("SOLUSDT", "4h")
        assertThat(cfg.htfVeto.enabled)
            .describedAs("SOLUSDT:4h should inherit htfVeto.enabled=true from '4h' override")
            .isTrue()
        assertThat(cfg.htfVeto.higherInterval).isEqualTo("1d")
        assertThat(cfg.htfVeto.sellHtfStochKMax).isEqualTo(100.0)
        assertThat(cfg.htfVeto.sellHtfRsiMax).isEqualTo(55.0)
        // Verify SOLUSDT:4h specific overrides
        assertThat(cfg.stochTrigger.buyKMax).isEqualTo(20.0)
        assertThat(cfg.stochTrigger.sellKMin).isEqualTo(80.0)
    }

    @Test
    fun `BTCUSDT 4h inherits htf-veto from 4h override`() {
        val cfg = config.signalConfigFor("BTCUSDT", "4h")
        assertThat(cfg.htfVeto.enabled).isTrue()
        assertThat(cfg.htfVeto.higherInterval).isEqualTo("1d")
        assertThat(cfg.htfVeto.sellHtfRsiMax).isEqualTo(55.0)
        // BTC-specific: emaGap
        assertThat(cfg.maxEmaGapPct).isEqualTo(3.0)
    }

    @Test
    fun `ETHUSDT 4h inherits htf-veto from 4h override`() {
        val cfg = config.signalConfigFor("ETHUSDT", "4h")
        assertThat(cfg.htfVeto.enabled).isTrue()
        assertThat(cfg.htfVeto.higherInterval).isEqualTo("1d")
        assertThat(cfg.htfVeto.sellHtfRsiMax).isEqualTo(55.0)
        // ETH-specific: stoch thresholds
        assertThat(cfg.stochTrigger.buyKMax).isEqualTo(25.0)
        assertThat(cfg.stochTrigger.sellKMin).isEqualTo(75.0)
    }

    // === Stop-Loss Config Tests ===

    @Test
    fun `default signal config has stop-loss NONE for both directions`() {
        val cfg = config.signal.stopLoss
        assertThat(cfg.buy.strategy).isEqualTo("NONE")
        assertThat(cfg.buy.param).isEqualTo(0.0)
        assertThat(cfg.sell.strategy).isEqualTo("NONE")
        assertThat(cfg.sell.param).isEqualTo(0.0)
    }

    @Test
    fun `BTCUSDT 1h has TIME_DECAY sell SL and NONE buy SL`() {
        val cfg = config.signalConfigFor("BTCUSDT", "1h")
        assertThat(cfg.stopLoss.buy.strategy).isEqualTo("NONE")
        assertThat(cfg.stopLoss.sell.strategy).isEqualTo("TIME_DECAY")
        assertThat(cfg.stopLoss.sell.param).isEqualTo(2.5)
        assertThat(cfg.stopLoss.sell.endParam).isEqualTo(1.0)
    }

    @Test
    fun `BTCUSDT 4h has FIXED_PCT 1_5 percent sell SL`() {
        val cfg = config.signalConfigFor("BTCUSDT", "4h")
        assertThat(cfg.stopLoss.buy.strategy).isEqualTo("NONE")
        assertThat(cfg.stopLoss.sell.strategy).isEqualTo("FIXED_PCT")
        assertThat(cfg.stopLoss.sell.param).isEqualTo(1.5)
    }

    @Test
    fun `ETHUSDT 1h has FIXED_PCT 2_5 percent sell SL`() {
        val cfg = config.signalConfigFor("ETHUSDT", "1h")
        assertThat(cfg.stopLoss.buy.strategy).isEqualTo("NONE")
        assertThat(cfg.stopLoss.sell.strategy).isEqualTo("FIXED_PCT")
        assertThat(cfg.stopLoss.sell.param).isEqualTo(2.5)
    }

    @Test
    fun `ETHUSDT 4h has ATR buy SL and FIXED_PCT sell SL`() {
        val cfg = config.signalConfigFor("ETHUSDT", "4h")
        assertThat(cfg.stopLoss.buy.strategy).isEqualTo("ATR")
        assertThat(cfg.stopLoss.buy.param).isEqualTo(1.0)
        assertThat(cfg.stopLoss.sell.strategy).isEqualTo("FIXED_PCT")
        assertThat(cfg.stopLoss.sell.param).isEqualTo(1.0)
    }

    @Test
    fun `SOLUSDT 1h has TIME_DECAY buy SL and FIXED_PCT sell SL`() {
        val cfg = config.signalConfigFor("SOLUSDT", "1h")
        assertThat(cfg.stopLoss.buy.strategy).isEqualTo("TIME_DECAY")
        assertThat(cfg.stopLoss.buy.param).isEqualTo(2.5)
        assertThat(cfg.stopLoss.buy.endParam).isEqualTo(1.0)
        assertThat(cfg.stopLoss.sell.strategy).isEqualTo("FIXED_PCT")
        assertThat(cfg.stopLoss.sell.param).isEqualTo(0.5)
    }

    @Test
    fun `SOLUSDT 4h has ATR buy SL and NONE sell SL`() {
        val cfg = config.signalConfigFor("SOLUSDT", "4h")
        assertThat(cfg.stopLoss.buy.strategy).isEqualTo("ATR")
        assertThat(cfg.stopLoss.buy.param).isEqualTo(0.5)
        assertThat(cfg.stopLoss.sell.strategy).isEqualTo("NONE")
    }

    // === Take-Profit Config Tests ===

    @Test
    fun `default signal config has take-profit with RR_RATIO and ATR strategies`() {
        val tp = config.signal.takeProfit
        assertThat(tp.tp1.strategy).isEqualTo("RR_RATIO")
        assertThat(tp.tp1.param).isEqualTo(1.0)
        assertThat(tp.tp2.strategy).isEqualTo("ATR")
        assertThat(tp.tp2.param).isEqualTo(2.0)
        assertThat(tp.tp3.strategy).isEqualTo("RR_RATIO")
        assertThat(tp.tp3.param).isEqualTo(3.0)
    }

    @Test
    fun `all symbol-interval overrides inherit default take-profit config`() {
        // TP config is set at default level only — all overrides should inherit it
        listOf("BTCUSDT", "ETHUSDT", "SOLUSDT").forEach { symbol ->
            listOf("1h", "4h").forEach { interval ->
                val tp = config.signalConfigFor(symbol, interval).takeProfit
                assertThat(tp.tp1.strategy)
                    .describedAs("$symbol:$interval tp1.strategy")
                    .isEqualTo("RR_RATIO")
                assertThat(tp.tp1.param)
                    .describedAs("$symbol:$interval tp1.param")
                    .isEqualTo(1.0)
                assertThat(tp.tp2.strategy)
                    .describedAs("$symbol:$interval tp2.strategy")
                    .isEqualTo("ATR")
                assertThat(tp.tp2.param)
                    .describedAs("$symbol:$interval tp2.param")
                    .isEqualTo(2.0)
                assertThat(tp.tp3.strategy)
                    .describedAs("$symbol:$interval tp3.strategy")
                    .isEqualTo("RR_RATIO")
                assertThat(tp.tp3.param)
                    .describedAs("$symbol:$interval tp3.param")
                    .isEqualTo(3.0)
            }
        }
    }

    // === Debug Dump ===

    @Test
    fun `all override keys dump for debugging`() {
        println("\n=== HTF VETO + STOP-LOSS + TAKE-PROFIT CONFIG DUMP ===")
        config.signalOverrides.forEach { (key, cfg) ->
            println("[$key] htfVeto: enabled=${cfg.htfVeto.enabled}, " +
                    "higher=${cfg.htfVeto.higherInterval}, " +
                    "buyRsi=${cfg.htfVeto.buyHtfRsiMin}-${cfg.htfVeto.buyHtfRsiMax}, " +
                    "sellStochMax=${cfg.htfVeto.sellHtfStochKMax}, " +
                    "sellRsiMax=${cfg.htfVeto.sellHtfRsiMax}")
            println("        stopLoss: buy=${cfg.stopLoss.buy.strategy}(${cfg.stopLoss.buy.param}), " +
                    "sell=${cfg.stopLoss.sell.strategy}(${cfg.stopLoss.sell.param})")
            println("        takeProfit: tp1=${cfg.takeProfit.tp1.strategy}(${cfg.takeProfit.tp1.param}), " +
                    "tp2=${cfg.takeProfit.tp2.strategy}(${cfg.takeProfit.tp2.param}), " +
                    "tp3=${cfg.takeProfit.tp3.strategy}(${cfg.takeProfit.tp3.param})")
        }

        // Also test signalConfigFor with the actual symbols
        listOf("BTCUSDT", "ETHUSDT", "SOLUSDT").forEach { symbol ->
            listOf("1h", "4h").forEach { interval ->
                val cfg = config.signalConfigFor(symbol, interval)
                println("signalConfigFor($symbol, $interval): " +
                        "htfVeto.enabled=${cfg.htfVeto.enabled}, " +
                        "SL.buy=${cfg.stopLoss.buy.strategy}(${cfg.stopLoss.buy.param}), " +
                        "SL.sell=${cfg.stopLoss.sell.strategy}(${cfg.stopLoss.sell.param}), " +
                        "TP: ${cfg.takeProfit.tp1.strategy}(${cfg.takeProfit.tp1.param})/" +
                        "${cfg.takeProfit.tp2.strategy}(${cfg.takeProfit.tp2.param})/" +
                        "${cfg.takeProfit.tp3.strategy}(${cfg.takeProfit.tp3.param})")
            }
        }
        println("=== END DUMP ===\n")
    }
}
