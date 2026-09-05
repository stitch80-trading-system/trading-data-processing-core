package com.stitch80.processing.signal

import com.stitch80.processing.config.EmaWaveConfig
import com.stitch80.processing.config.EmaWaveCooldownConfig
import com.stitch80.processing.config.EmaWaveEntryConfig
import com.stitch80.processing.config.EmaWaveExitConfig
import com.stitch80.processing.config.EmaWavePyramidingConfig
import com.stitch80.processing.config.EmaWaveRegimeFilterConfig
import com.stitch80.processing.config.EmaWaveRibbonConfig
import com.stitch80.processing.config.EmaWaveStopLossConfig
import com.stitch80.processing.config.EmaWaveTrailingSlConfig
import com.stitch80.processing.config.EmaWaveTrendConfig
import com.stitch80.processing.state.IndicatorState

/**
 * Shared fixtures for the EMA Wave detector tests.
 *
 * Both builders default to the production values in `application.conf`, so a test overrides
 * only the one knob it is actually about and the rest stays realistic. Constructing the config
 * directly (rather than loading HOCON) keeps each test independent of the config file, which
 * Phase 4 is about to replace with a registry.
 *
 * The ribbon defaults describe a wide, unambiguous channel — EMA(34 Low) 90, EMA(34 Close) 100,
 * EMA(34 High) 110 — so "inside the ribbon", "above" and "below" are obvious at a glance and a
 * close of 100.0 sits exactly on the midline.
 */
internal object EmaWaveFixtures {

    fun config(
        enabled: Boolean = true,
        forwardSignals: Boolean = false,
        ribbonPeriod: Int = 34,
        signalFastPeriod: Int = 8,
        signalSlowPeriod: Int = 21,
        minBarsAboveBelow: Int = 5,
        crossoverHoldBars: Int = 3,
        requireRibbonSlope: Boolean = false,
        ribbonSlopeLookback: Int = 5,
        reversalCandle: Boolean = true,
        ribbonMidpoint: Boolean = true,
        ema21Confluence: Boolean = true,
        volumeConfirmation: Boolean = false,
        volumeSmaPeriod: Int = 20,
        slStrategy: String = "ATR_OFFSET",
        trailingSlStrategy: String = "NONE",
        regimeMode: String = "NONE",
        adxThreshold: Double = 25.0,
        adxPeriod: Int = 14,
        atrPercentilePeriod: Int = 20,
        cooldownBars: Int = 20,
        globalCooldownBars: Int = 10,
    ) = EmaWaveConfig(
        enabled = enabled,
        forwardSignals = forwardSignals,
        ribbon = EmaWaveRibbonConfig(
            ribbonPeriod = ribbonPeriod,
            signalFastPeriod = signalFastPeriod,
            signalSlowPeriod = signalSlowPeriod,
        ),
        trend = EmaWaveTrendConfig(
            minBarsAboveBelow = minBarsAboveBelow,
            crossoverHoldBars = crossoverHoldBars,
            requireRibbonSlope = requireRibbonSlope,
            ribbonSlopeLookback = ribbonSlopeLookback,
        ),
        entry = EmaWaveEntryConfig(
            reversalCandle = reversalCandle,
            ribbonMidpoint = ribbonMidpoint,
            ema21Confluence = ema21Confluence,
            volumeConfirmation = volumeConfirmation,
            volumeSmaPeriod = volumeSmaPeriod,
        ),
        stopLoss = EmaWaveStopLossConfig(
            strategy = slStrategy,
            atrMultiplier = 1.0,
            swingLookback = 10,
            swingConfirmBars = 2,
            ribbonOffsetMultiplier = 1.0,
        ),
        trailingSl = EmaWaveTrailingSlConfig(
            strategy = trailingSlStrategy,
            ribbonAtrMultiplier = 0.5,
            ema21ProfitThreshold = 1.0,
            chandelierAtrMultiplier = 3.0,
            chandelierLookback = 22,
        ),
        exit = EmaWaveExitConfig(
            emaCrossoverExit = true,
            rsiDivergenceWarning = false,
            ribbonCloseExit = true,
            ribbonCloseConsecutive = 3,
        ),
        regimeFilter = EmaWaveRegimeFilterConfig(
            mode = regimeMode,
            adxThreshold = adxThreshold,
            adxPeriod = adxPeriod,
            atrPercentilePeriod = atrPercentilePeriod,
        ),
        pyramiding = EmaWavePyramidingConfig(
            enabled = false,
            maxAddons = 3,
            sizeScaling = listOf(1.0, 0.5, 0.25),
        ),
        cooldown = EmaWaveCooldownConfig(
            cooldownBars = cooldownBars,
            globalCooldownBars = globalCooldownBars,
        ),
    )

    /**
     * A state that is past ribbon warmup, so `detect()` gets beyond its NaN guard.
     *
     * Cooldown bars default to -1 ("never fired"), which always passes the cooldown check, and
     * `barIndex` is far from zero so a test can set a `last*Bar` close to it without going
     * negative.
     */
    fun warmedState(
        barIndex: Long = 100L,
        ema34High: Double = 110.0,
        ema34Close: Double = 100.0,
        ema34Low: Double = 90.0,
        ema8: Double = 105.0,
        ema21: Double = 100.0,
        prevEma8: Double = Double.NaN,
        prevEma21: Double = Double.NaN,
        trend: String = "NONE",
        barsAboveRibbon: Int = 0,
        barsBelowRibbon: Int = 0,
        crossoverDirection: String = "NONE",
        barsSinceCrossover: Int = 0,
        prevOpen: Double = Double.NaN,
        prevClose: Double = Double.NaN,
        prevHigh: Double = Double.NaN,
        prevLow: Double = Double.NaN,
        prevInsideBar: Boolean = false,
        lastBuyBar: Long = -1L,
        lastSellBar: Long = -1L,
        lastSignalBar: Long = -1L,
        adxValue: Double = Double.NaN,
        atrValue: Double = Double.NaN,
        volumeBuffer: MutableList<Double> = mutableListOf(),
        atrSmaBuffer: MutableList<Double> = mutableListOf(),
        ribbonHighHistory: MutableList<Double> = mutableListOf(),
    ) = IndicatorState(
        barIndex = barIndex,
        emaWave34High = ema34High,
        emaWave34Close = ema34Close,
        emaWave34Low = ema34Low,
        emaWave8 = ema8,
        emaWave21 = ema21,
        emaWavePrevEma8 = prevEma8,
        emaWavePrevEma21 = prevEma21,
        emaWaveTrend = trend,
        emaWaveBarsAboveRibbon = barsAboveRibbon,
        emaWaveBarsBelowRibbon = barsBelowRibbon,
        emaWaveCrossoverDirection = crossoverDirection,
        emaWaveBarsSinceCrossover = barsSinceCrossover,
        prevOpen = prevOpen,
        prevClose = prevClose,
        prevHigh = prevHigh,
        prevLow = prevLow,
        emaWavePrevInsideBar = prevInsideBar,
        emaWaveLastBuyBar = lastBuyBar,
        emaWaveLastSellBar = lastSellBar,
        emaWaveLastSignalBar = lastSignalBar,
        adxValue = adxValue,
        atrValue = atrValue,
        emaWaveVolumeBuffer = volumeBuffer,
        emaWaveAtrSmaBuffer = atrSmaBuffer,
        emaWaveRibbon34HighHistory = ribbonHighHistory,
    )
}
