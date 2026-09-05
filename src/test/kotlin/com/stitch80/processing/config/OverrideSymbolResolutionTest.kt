package com.stitch80.processing.config

import com.typesafe.config.ConfigFactory
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

/**
 * Verifies that per-symbol overrides resolve for the symbol strings the pipeline
 * actually produces.
 *
 * Hyperliquid HIP-3 assets carry the builder-dex prefix in the candle symbol:
 * the API echoes `s = "xyz:GOLD"` and every producer uppercases it to "XYZ:GOLD"
 * (WebSocket, warmup, and historical-loader paths all agree). Override keys must
 * therefore use the prefixed form — an unprefixed "GOLD:1d" key can never match
 * and its tuning silently falls back to defaults.
 */
class OverrideSymbolResolutionTest {

    private val config = AppConfig.load()

    @Test
    fun `ADX regime filter resolves for prefixed HIP-3 commodity and forex symbols`() {
        val adxTuned = listOf(
            "XYZ:GOLD", "XYZ:SILVER", "XYZ:CL", "XYZ:BRENTOIL", "XYZ:COPPER",
            "XYZ:NATGAS", "XYZ:EUR", "XYZ:GBP", "XYZ:JPY", "XYZ:DXY", "XYZ:NVDA"
        )
        for (symbol in adxTuned) {
            val cfg = config.emaWaveConfigFor(symbol, "1d")
            assertThat(cfg.regimeFilter.mode)
                .describedAs("$symbol:1d should resolve the ADX override (symbols on the wire carry the dex prefix)")
                .isEqualTo("ADX")
        }
    }

    @Test
    fun `trending assets and crypto keep the regime filter off`() {
        val defaultTuned = listOf("XYZ:SP500", "XYZ:XYZ100", "XYZ:TSLA", "XYZ:AAPL", "BTC", "ETH", "SOL")
        for (symbol in defaultTuned) {
            val cfg = config.emaWaveConfigFor(symbol, "1d")
            assertThat(cfg.regimeFilter.mode)
                .describedAs("$symbol:1d should use the default regime filter")
                .isEqualTo("NONE")
        }
    }

    /**
     * The two tests above never exercise a symbol that actually has an override, so they
     * would still pass even if `emaWaveConfigFor` always returned the default config. These
     * pin the real "XYZ:GOLD:1d" ADX override from application.conf and confirm a near-miss
     * key — missing the dex prefix, or targeting the wrong interval — genuinely falls back
     * to the default instead of also (accidentally) matching.
     */
    @Test
    fun `ADX override for XYZ GOLD applies, but the unprefixed near-miss key GOLD falls back to default`() {
        assertThat(config.emaWaveConfigFor("XYZ:GOLD", "1d").regimeFilter.mode)
            .describedAs("XYZ:GOLD:1d has a real override in application.conf and must resolve to ADX")
            .isEqualTo("ADX")

        assertThat(config.emaWaveConfigFor("GOLD", "1d").regimeFilter.mode)
            .describedAs("GOLD:1d (missing the HIP-3 dex prefix) matches no override key and must fall back to the default")
            .isEqualTo("NONE")
    }

    @Test
    fun `ADX override for XYZ GOLD applies only at 1d - the 4h near-miss key falls back to default`() {
        assertThat(config.emaWaveConfigFor("XYZ:GOLD", "1d").regimeFilter.mode)
            .describedAs("control: XYZ:GOLD:1d has a real override and must resolve to ADX")
            .isEqualTo("ADX")

        assertThat(config.emaWaveConfigFor("XYZ:GOLD", "4h").regimeFilter.mode)
            .describedAs("XYZ:GOLD:4h (the override is 1d-only) matches no override key and must fall back to the default")
            .isEqualTo("NONE")
    }

    /**
     * Composite keys split symbol and interval at the LAST colon. A symbol that
     * itself contains a colon ("XYZ:GOLD") must still inherit the interval-level
     * override in the 3-level merge chain (symbol:interval → interval → default).
     */
    @Test
    fun `ema-wave override for colon-bearing symbol inherits interval override`() {
        val overlay = ConfigFactory.parseString(
            """
            app.ema-wave.overrides {
              "1d" { cooldown.cooldown-bars = 99 }
              "XYZ:GOLD:1d" { regime-filter.mode = "ADX" }
            }
            """.trimIndent()
        )
        val cfg = AppConfig.from(overlay.withFallback(ConfigFactory.load()).resolve().getConfig("app"))

        val resolved = cfg.emaWaveConfigFor("XYZ:GOLD", "1d")
        assertThat(resolved.regimeFilter.mode).isEqualTo("ADX")
        assertThat(resolved.cooldown.cooldownBars)
            .describedAs("XYZ:GOLD:1d should inherit cooldown-bars from the '1d' interval override")
            .isEqualTo(99)
    }

    @Test
    fun `signal override for colon-bearing symbol inherits interval override`() {
        val overlay = ConfigFactory.parseString(
            """
            app.signal.overrides {
              "XYZ:GOLD:1h" { momentum.buy-rsi-max = 33.0 }
            }
            """.trimIndent()
        )
        val cfg = AppConfig.from(overlay.withFallback(ConfigFactory.load()).resolve().getConfig("app"))

        val resolved = cfg.signalConfigFor("XYZ:GOLD", "1h")
        assertThat(resolved.momentum.buyRsiMax).isEqualTo(33.0)
        assertThat(resolved.htfVeto.enabled)
            .describedAs("XYZ:GOLD:1h should inherit htf-veto from the '1h' interval override")
            .isTrue()
    }
}
