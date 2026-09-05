package com.stitch80.processing.signal

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

/**
 * Pins the EMA Wave entry-trigger layer: which of the six BUY/five SELL trigger patterns fires
 * for a given bar, the fixed priority order between them when several fire at once, and the two
 * gates that run after a trigger is found — the regime filter and the ribbon-slope check.
 *
 * This layer decides not just *whether* a signal fires but *which* `signalType` gets reported,
 * and every downstream consumer (notification formatting, backtest trigger-mix analysis) keys
 * off that string. A silent change to the priority order, or to which triggers are mutually
 * exclusive, would move the reported mix of trigger types without changing signal counts —
 * exactly the kind of regression a pass/fail test on counts alone would miss.
 *
 * `isRegimeFilterPassed`'s ATR branch and the ribbon-slope check both fail open on insufficient
 * history (F5 in docs/plans/2026-09-04-phase3-test-plan.md). Those tests are marked `// KNOWN:`
 * and pin today's behaviour rather than the presumably-intended one; Phase 3 characterises this
 * defect instead of fixing it, per decision D11 in that document.
 *
 * Every test drives `EmaWaveSignalDetector.detect()` directly with a hand-built `IndicatorState`
 * from `EmaWaveFixtures.warmedState(...)`, so each trigger, gate or priority claim is isolated
 * from the rest of the pipeline rather than relying on a specific historical bar sequence.
 */
class EmaWaveSignalDetectorTriggersTest {

    // === BUY ENTRY TRIGGERS (in isolation) ===

    @Test
    fun `BULLISH_ENGULFING fires when the current candle engulfs the previous bearish candle`() {
        val config = EmaWaveFixtures.config()
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
            prevOpen = 100.0,
            prevClose = 95.0,
        )
        val detector = EmaWaveSignalDetector(config)

        // close > prevOpen, open < prevClose, close > open — engulfs the prior down candle.
        val result = detector.detect(state = state, open = 94.0, close = 101.0, high = 102.0, low = 93.0, volume = 1000.0)

        assertThat(result.signal).isEqualTo("BUY")
        assertThat(result.signalType).isEqualTo("BULLISH_ENGULFING")
    }

    @Test
    fun `BULLISH_HAMMER fires on a small body with a long lower wick and a short upper wick`() {
        val config = EmaWaveFixtures.config()
        // prevOpen/prevClose left NaN (fixture default) so isBullishEngulfing short-circuits false.
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
        )
        val detector = EmaWaveSignalDetector(config)

        // body=1, range=7.5: body < 0.3*range, lowerWick(6) > 2*body, upperWick(0.5) < body.
        val result = detector.detect(state = state, open = 101.0, close = 102.0, high = 102.5, low = 95.0, volume = 1000.0)

        assertThat(result.signal).isEqualTo("BUY")
        assertThat(result.signalType).isEqualTo("BULLISH_HAMMER")
    }

    @Test
    fun `INSIDE_BAR_BREAKOUT fires on a close above the previous inside bar's high`() {
        val config = EmaWaveFixtures.config()
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
            prevInsideBar = true,
            prevHigh = 95.0,
        )
        val detector = EmaWaveSignalDetector(config)

        // body=5, range=7: body is NOT < 0.3*range, so this is not also read as a hammer.
        val result = detector.detect(state = state, open = 100.0, close = 105.0, high = 106.0, low = 99.0, volume = 1000.0)

        assertThat(result.signal).isEqualTo("BUY")
        assertThat(result.signalType).isEqualTo("INSIDE_BAR_BREAKOUT")
    }

    @Test
    fun `RIBBON_MIDPOINT fires when close sits within 0_1 percent of EMA(34 Close)`() {
        val config = EmaWaveFixtures.config(reversalCandle = false)
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
        )
        val detector = EmaWaveSignalDetector(config)

        // tolerance = 100.0 * 0.001 = 0.1; |100.05 - 100.0| = 0.05 is inside it.
        val result = detector.detect(state = state, open = 99.9, close = 100.05, high = 100.5, low = 99.5, volume = 1000.0)

        assertThat(result.signal).isEqualTo("BUY")
        assertThat(result.signalType).isEqualTo("RIBBON_MIDPOINT")
    }

    @Test
    fun `EMA21_CONFLUENCE fires on a BUY pullback that closes at or below EMA(21)`() {
        val config = EmaWaveFixtures.config(reversalCandle = false, ribbonMidpoint = false)
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
        )
        val detector = EmaWaveSignalDetector(config)

        // close(98) <= EMA(21) default of 100.0.
        val result = detector.detect(state = state, open = 98.0, close = 98.0, high = 98.5, low = 97.5, volume = 1000.0)

        assertThat(result.signal).isEqualTo("BUY")
        assertThat(result.signalType).isEqualTo("EMA21_CONFLUENCE")
    }

    @Test
    fun `VOLUME_CONFIRMED fires when volume exceeds the trailing volume SMA`() {
        val config = EmaWaveFixtures.config(
            reversalCandle = false,
            ribbonMidpoint = false,
            ema21Confluence = false,
            volumeConfirmation = true,
            volumeSmaPeriod = 2,
        )
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
            volumeBuffer = mutableListOf(100.0),
        )
        val detector = EmaWaveSignalDetector(config)

        // detect() appends 200.0 first, giving a buffer of [100, 200] (size == period, no trim);
        // SMA = 150, and 200 > 150.
        val result = detector.detect(state = state, open = 99.0, close = 99.0, high = 99.5, low = 98.5, volume = 200.0)

        assertThat(result.signal).isEqualTo("BUY")
        assertThat(result.signalType).isEqualTo("VOLUME_CONFIRMED")
    }

    // === SELL ENTRY TRIGGERS (in isolation) ===

    @Test
    fun `BEARISH_ENGULFING fires when the current candle engulfs the previous bullish candle`() {
        val config = EmaWaveFixtures.config()
        val state = EmaWaveFixtures.warmedState(
            trend = "BEARISH",
            crossoverDirection = "BEARISH",
            barsSinceCrossover = 3,
            prevOpen = 100.0,
            prevClose = 105.0,
        )
        val detector = EmaWaveSignalDetector(config)

        // close < prevOpen, open > prevClose, close < open — engulfs the prior up candle.
        val result = detector.detect(state = state, open = 106.0, close = 99.0, high = 107.0, low = 98.0, volume = 1000.0)

        assertThat(result.signal).isEqualTo("SELL")
        assertThat(result.signalType).isEqualTo("BEARISH_ENGULFING")
    }

    @Test
    fun `BEARISH_HAMMER fires on a small body with a long upper wick and a short lower wick`() {
        val config = EmaWaveFixtures.config()
        val state = EmaWaveFixtures.warmedState(
            trend = "BEARISH",
            crossoverDirection = "BEARISH",
            barsSinceCrossover = 3,
        )
        val detector = EmaWaveSignalDetector(config)

        // body=1, range=9.5: body < 0.3*range, upperWick(8) > 2*body, lowerWick(0.5) < body.
        val result = detector.detect(state = state, open = 100.0, close = 99.0, high = 108.0, low = 98.5, volume = 1000.0)

        assertThat(result.signal).isEqualTo("SELL")
        assertThat(result.signalType).isEqualTo("BEARISH_HAMMER")
    }

    @Test
    fun `INSIDE_BAR_BREAKOUT fires on a close below the previous inside bar's low`() {
        val config = EmaWaveFixtures.config()
        val state = EmaWaveFixtures.warmedState(
            trend = "BEARISH",
            crossoverDirection = "BEARISH",
            barsSinceCrossover = 3,
            prevInsideBar = true,
            prevLow = 100.0,
        )
        val detector = EmaWaveSignalDetector(config)

        // body=4, range=7: body is NOT < 0.3*range, so this is not also read as a hammer.
        val result = detector.detect(state = state, open = 99.0, close = 95.0, high = 101.0, low = 94.0, volume = 1000.0)

        assertThat(result.signal).isEqualTo("SELL")
        assertThat(result.signalType).isEqualTo("INSIDE_BAR_BREAKOUT")
    }

    @Test
    fun `RIBBON_MIDPOINT fires on the SELL path under the same 0_1 percent tolerance`() {
        val config = EmaWaveFixtures.config(reversalCandle = false)
        val state = EmaWaveFixtures.warmedState(
            trend = "BEARISH",
            crossoverDirection = "BEARISH",
            barsSinceCrossover = 3,
        )
        val detector = EmaWaveSignalDetector(config)

        // |99.95 - 100.0| = 0.05 is inside the 0.1 tolerance.
        val result = detector.detect(state = state, open = 100.0, close = 99.95, high = 100.5, low = 99.4, volume = 1000.0)

        assertThat(result.signal).isEqualTo("SELL")
        assertThat(result.signalType).isEqualTo("RIBBON_MIDPOINT")
    }

    @Test
    fun `EMA21_CONFLUENCE fires on a SELL pullback that closes at or above EMA(21)`() {
        val config = EmaWaveFixtures.config(reversalCandle = false, ribbonMidpoint = false)
        val state = EmaWaveFixtures.warmedState(
            trend = "BEARISH",
            crossoverDirection = "BEARISH",
            barsSinceCrossover = 3,
        )
        val detector = EmaWaveSignalDetector(config)

        // close(102) >= EMA(21) default of 100.0.
        val result = detector.detect(state = state, open = 102.0, close = 102.0, high = 102.5, low = 101.5, volume = 1000.0)

        assertThat(result.signal).isEqualTo("SELL")
        assertThat(result.signalType).isEqualTo("EMA21_CONFLUENCE")
    }

    // === TRIGGER PRIORITY ===

    @Test
    fun `top-level priority - engulfing wins over ribbon midpoint and EMA21 confluence when all three fire`() {
        val config = EmaWaveFixtures.config() // all trigger groups enabled (fixture defaults)
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
            prevOpen = 95.0,
            prevClose = 90.0,
        )
        val detector = EmaWaveSignalDetector(config)

        // close=99.95 makes all three true at once:
        //   engulfing: prevClose(90) < prevOpen(95) [previous candle bearish], 99.95 >
        //     prevOpen(95), open(80) < prevClose(90), 99.95 > 80
        //   ribbonMidpoint: |99.95 - 100.0| = 0.05 <= 0.1 tolerance
        //   ema21Confluence: 99.95 <= EMA(21) default of 100.0
        val result = detector.detect(state = state, open = 80.0, close = 99.95, high = 100.0, low = 79.0, volume = 1000.0)

        assertThat(result.signal).isEqualTo("BUY")
        assertThat(result.signalType).isEqualTo("BULLISH_ENGULFING")
    }

    @Test
    fun `reversal-candle sub-priority - hammer wins over inside-bar-breakout when both fire`() {
        val config = EmaWaveFixtures.config()
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
            prevInsideBar = true,
            prevHigh = 99.0,
        )
        val detector = EmaWaveSignalDetector(config)

        // Same hammer shape as the isolated hammer test (body=1, range=7.5) — also satisfies
        // inside-bar-breakout since close(102) > prevHigh(99) and prevInsideBar is true.
        val result = detector.detect(state = state, open = 101.0, close = 102.0, high = 102.5, low = 95.0, volume = 1000.0)

        assertThat(result.signal).isEqualTo("BUY")
        assertThat(result.signalType).isEqualTo("BULLISH_HAMMER")
    }

    // === DISABLED TRIGGER GROUP ===

    @Test
    fun `a disabled reversal-candle group never returns BULLISH_ENGULFING even when the pattern is present`() {
        val config = EmaWaveFixtures.config(reversalCandle = false)
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
            prevOpen = 100.0,
            prevClose = 95.0,
        )
        val detector = EmaWaveSignalDetector(config)

        // Same engulfing-shaped bar as the isolated BULLISH_ENGULFING test. close=101 also fails
        // to match ribbonMidpoint (|101-100|=1 > 0.1 tolerance) and ema21Confluence (101 is not
        // <= EMA(21) 100.0), both of which stay enabled here — so the result is fully empty, not
        // merely a different type.
        val result = detector.detect(state = state, open = 94.0, close = 101.0, high = 102.0, low = 93.0, volume = 1000.0)

        assertThat(result.signal).isNull()
        assertThat(result.signalType).isNull()
    }

    // === ENGULFING REQUIRES A DIRECTION CHANGE (regression) ===

    @Test
    fun `BULLISH_ENGULFING does not fire for a continuation candle nested inside a bullish previous candle`() {
        val config = EmaWaveFixtures.config(ribbonMidpoint = false, ema21Confluence = false, volumeConfirmation = false)
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
            prevOpen = 90.0,
            prevClose = 95.0, // previous candle is BULLISH (open < close) — nothing to reverse
        )
        val detector = EmaWaveSignalDetector(config)

        // A small bullish candle sitting inside the previous bullish body still satisfies the raw
        // shape conditions (close > prevOpen, open < prevClose, close > open): 94 > 90, 91 < 95,
        // 94 > 91. That is a same-direction continuation, not a reversal, so it must not fire.
        // Hammer/inside-bar-breakout/ribbon-midpoint/EMA21-confluence are all excluded above, so
        // a regression here surfaces as an actual signal rather than a different trigger type.
        val result = detector.detect(state = state, open = 91.0, close = 94.0, high = 94.5, low = 90.5, volume = 1000.0)

        assertThat(result.signal).isNull()
        assertThat(result.signalType).isNull()
    }

    @Test
    fun `BEARISH_ENGULFING does not fire for a continuation candle nested inside a bearish previous candle`() {
        val config = EmaWaveFixtures.config(ribbonMidpoint = false, ema21Confluence = false, volumeConfirmation = false)
        val state = EmaWaveFixtures.warmedState(
            trend = "BEARISH",
            crossoverDirection = "BEARISH",
            barsSinceCrossover = 3,
            prevOpen = 95.0,
            prevClose = 90.0, // previous candle is BEARISH (open > close) — nothing to reverse
        )
        val detector = EmaWaveSignalDetector(config)

        // Mirror of the bullish case above: a small bearish candle nested inside the previous
        // bearish body satisfies the raw shape conditions (close < prevOpen, open > prevClose,
        // close < open): 91 < 95, 94 > 90, 91 < 94. Same-direction continuation, not a reversal.
        val result = detector.detect(state = state, open = 94.0, close = 91.0, high = 94.5, low = 90.5, volume = 1000.0)

        assertThat(result.signal).isNull()
        assertThat(result.signalType).isNull()
    }

    // === ZERO-BODY CANDLE IS NOT A HAMMER ===

    @Test
    fun `a zero-body doji is never BULLISH_HAMMER because upperWick less than body is unsatisfiable at body zero`() {
        val config = EmaWaveFixtures.config(ribbonMidpoint = false, ema21Confluence = false, volumeConfirmation = false)
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
        )
        val detector = EmaWaveSignalDetector(config)

        // open == close, so body == 0.0. Long lower wick (9.5), short upper wick (0.5): this
        // looks like a hammer shape apart from the body, but isBullishHammer requires
        // upperWick < body, and 0.5 < 0.0 is false — so it can never fire on a doji.
        val result = detector.detect(state = state, open = 100.0, close = 100.0, high = 100.5, low = 90.5, volume = 1000.0)

        assertThat(result.signal).isNull()
        assertThat(result.signalType).isNull()
    }

    // === REGIME FILTER: ADX ===

    @Test
    fun `ADX regime filter blocks when adxValue is below the threshold`() {
        val config = EmaWaveFixtures.config(regimeMode = "ADX", adxThreshold = 25.0)
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
            adxValue = 24.0,
        )
        val detector = EmaWaveSignalDetector(config)

        // EMA21_CONFLUENCE would otherwise fire: close(99) <= EMA(21) 100.0.
        val result = detector.detect(state = state, open = 99.0, close = 99.0, high = 99.5, low = 98.5, volume = 1000.0)

        assertThat(result.signal).isNull()
    }

    @Test
    fun `ADX regime filter blocks when adxValue exactly equals the threshold because the code uses strictly-greater-than`() {
        val config = EmaWaveFixtures.config(regimeMode = "ADX", adxThreshold = 25.0)
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
            adxValue = 25.0,
        )
        val detector = EmaWaveSignalDetector(config)

        val result = detector.detect(state = state, open = 99.0, close = 99.0, high = 99.5, low = 98.5, volume = 1000.0)

        assertThat(result.signal).isNull()
    }

    @Test
    fun `ADX regime filter passes when adxValue is strictly above the threshold`() {
        val config = EmaWaveFixtures.config(regimeMode = "ADX", adxThreshold = 25.0)
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
            adxValue = 26.0,
        )
        val detector = EmaWaveSignalDetector(config)

        val result = detector.detect(state = state, open = 99.0, close = 99.0, high = 99.5, low = 98.5, volume = 1000.0)

        assertThat(result.signal).isEqualTo("BUY")
        assertThat(result.signalType).isEqualTo("EMA21_CONFLUENCE")
    }

    // === REGIME FILTER: ATR (fails open — KNOWN F5) ===

    @Test
    fun `KNOWN F5 - ATR regime filter passes when the SMA buffer is shorter than atrPercentilePeriod`() {
        // docs/plans/2026-09-04-phase3-test-plan.md: isAtrAboveSma fails open on a short buffer.
        val config = EmaWaveFixtures.config(regimeMode = "ATR", atrPercentilePeriod = 20)
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
            atrValue = 5.0,
            atrSmaBuffer = mutableListOf(), // size 0 < atrPercentilePeriod(20)
        )
        val detector = EmaWaveSignalDetector(config)

        val result = detector.detect(state = state, open = 99.0, close = 99.0, high = 99.5, low = 98.5, volume = 1000.0)

        assertThat(result.signal).isEqualTo("BUY")
        assertThat(result.signalType).isEqualTo("EMA21_CONFLUENCE")
    }

    @Test
    fun `KNOWN F5 - ATR regime filter passes when atrValue is NaN even with a full SMA buffer`() {
        // docs/plans/2026-09-04-phase3-test-plan.md: isAtrAboveSma fails open on NaN atrValue.
        // The buffer is deliberately filled to atrPercentilePeriod with a value ATR(NaN) could
        // never beat (NaN > 5.0 is false), so a pass here can only be the NaN short-circuit —
        // not an accidental pass through the size check.
        val config = EmaWaveFixtures.config(regimeMode = "ATR", atrPercentilePeriod = 20)
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
            atrValue = Double.NaN,
            atrSmaBuffer = MutableList(20) { 5.0 },
        )
        val detector = EmaWaveSignalDetector(config)

        val result = detector.detect(state = state, open = 99.0, close = 99.0, high = 99.5, low = 98.5, volume = 1000.0)

        assertThat(result.signal).isEqualTo("BUY")
        assertThat(result.signalType).isEqualTo("EMA21_CONFLUENCE")
    }

    // === RIBBON SLOPE (fails open on short history — KNOWN F5) ===

    @Test
    fun `KNOWN F5 - ribbon slope check passes when history is shorter than lookback plus one, even sloping down`() {
        // docs/plans/2026-09-04-phase3-test-plan.md: isRibbonSlopingUp fails open on short
        // history. The pre-populated history actually slopes DOWN (130 -> 120 -> current 110),
        // which would normally block a BULLISH slope check — it passes anyway because there
        // are only 3 points against a lookback of 5 (needs 6).
        val config = EmaWaveFixtures.config(requireRibbonSlope = true, ribbonSlopeLookback = 5)
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
            ribbonHighHistory = mutableListOf(130.0, 120.0),
        )
        val detector = EmaWaveSignalDetector(config)

        val result = detector.detect(state = state, open = 99.0, close = 99.0, high = 99.5, low = 98.5, volume = 1000.0)

        assertThat(result.signal).isEqualTo("BUY")
        assertThat(result.signalType).isEqualTo("EMA21_CONFLUENCE")
    }

    @Test
    fun `ribbon slope check passes a BUY when the ribbon is genuinely sloping up with sufficient history`() {
        val config = EmaWaveFixtures.config(requireRibbonSlope = true, ribbonSlopeLookback = 5)
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
            // 5 pre-populated points; detect() appends the current EMA(34 High) of 110.0 as the
            // 6th, satisfying size >= lookback+1. 110.0 > history[0] (100.0) — sloping up.
            ribbonHighHistory = mutableListOf(100.0, 102.0, 104.0, 106.0, 108.0),
        )
        val detector = EmaWaveSignalDetector(config)

        val result = detector.detect(state = state, open = 99.0, close = 99.0, high = 99.5, low = 98.5, volume = 1000.0)

        assertThat(result.signal).isEqualTo("BUY")
        assertThat(result.signalType).isEqualTo("EMA21_CONFLUENCE")
    }

    @Test
    fun `ribbon slope check blocks a BUY when the ribbon is genuinely sloping down with sufficient history`() {
        val config = EmaWaveFixtures.config(requireRibbonSlope = true, ribbonSlopeLookback = 5)
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
            // After detect() appends the current EMA(34 High) of 110.0 as the 6th point,
            // 110.0 < history[0] (120.0) — sloping down, which blocks a BULLISH slope check.
            ribbonHighHistory = mutableListOf(120.0, 118.0, 116.0, 114.0, 112.0),
        )
        val detector = EmaWaveSignalDetector(config)

        val result = detector.detect(state = state, open = 99.0, close = 99.0, high = 99.5, low = 98.5, volume = 1000.0)

        assertThat(result.signal).isNull()
    }

    @Test
    fun `ribbon slope check passes a SELL when the ribbon is genuinely sloping down with sufficient history`() {
        val config = EmaWaveFixtures.config(requireRibbonSlope = true, ribbonSlopeLookback = 5)
        val state = EmaWaveFixtures.warmedState(
            trend = "BEARISH",
            crossoverDirection = "BEARISH",
            barsSinceCrossover = 3,
            ribbonHighHistory = mutableListOf(120.0, 118.0, 116.0, 114.0, 112.0),
        )
        val detector = EmaWaveSignalDetector(config)

        // EMA21_CONFLUENCE (sell): close(101) >= EMA(21) default of 100.0.
        val result = detector.detect(state = state, open = 101.0, close = 101.0, high = 101.5, low = 100.5, volume = 1000.0)

        assertThat(result.signal).isEqualTo("SELL")
        assertThat(result.signalType).isEqualTo("EMA21_CONFLUENCE")
    }

    // === COOLDOWN ===

    @Test
    fun `per-direction cooldown blocks a same-direction signal before cooldownBars have elapsed`() {
        val config = EmaWaveFixtures.config() // cooldownBars defaults to 20
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
            lastBuyBar = 85L, // barIndex(100) - 85 = 15 < cooldownBars(20)
        )
        val detector = EmaWaveSignalDetector(config)

        val result = detector.detect(state = state, open = 99.0, close = 99.0, high = 99.5, low = 98.5, volume = 1000.0)

        assertThat(result.signal).isNull()
    }

    @Test
    fun `global cooldown blocks any signal before globalCooldownBars have elapsed since the last signal`() {
        val config = EmaWaveFixtures.config() // globalCooldownBars defaults to 10
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
            lastSignalBar = 95L, // barIndex(100) - 95 = 5 < globalCooldownBars(10)
        )
        val detector = EmaWaveSignalDetector(config)

        val result = detector.detect(state = state, open = 99.0, close = 99.0, high = 99.5, low = 98.5, volume = 1000.0)

        assertThat(result.signal).isNull()
    }

    @Test
    fun `a never-fired lastBar of negative one always passes cooldown`() {
        val config = EmaWaveFixtures.config()
        // lastBuyBar and lastSignalBar both default to -1L ("never fired").
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
        )
        val detector = EmaWaveSignalDetector(config)

        val result = detector.detect(state = state, open = 99.0, close = 99.0, high = 99.5, low = 98.5, volume = 1000.0)

        assertThat(result.signal).isEqualTo("BUY")
        assertThat(result.signalType).isEqualTo("EMA21_CONFLUENCE")
    }

    @Test
    fun `cooldown passes at the exact boundary where currentBar minus lastBar equals cooldownBars`() {
        val config = EmaWaveFixtures.config(cooldownBars = 5)
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
            lastBuyBar = 95L, // barIndex(100) - 95 = 5 >= cooldownBars(5)
        )
        val detector = EmaWaveSignalDetector(config)

        val result = detector.detect(state = state, open = 99.0, close = 99.0, high = 99.5, low = 98.5, volume = 1000.0)

        assertThat(result.signal).isEqualTo("BUY")
        assertThat(result.signalType).isEqualTo("EMA21_CONFLUENCE")
    }

    @Test
    fun `cooldown blocks one bar short of the boundary`() {
        val config = EmaWaveFixtures.config(cooldownBars = 5)
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
            lastBuyBar = 96L, // barIndex(100) - 96 = 4 < cooldownBars(5)
        )
        val detector = EmaWaveSignalDetector(config)

        val result = detector.detect(state = state, open = 99.0, close = 99.0, high = 99.5, low = 98.5, volume = 1000.0)

        assertThat(result.signal).isNull()
    }
}
