package com.stitch80.processing.metrics

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer

/** Why a candle record was not processed; the `reason` tag of the skipped counter. */
enum class SkipReason(val tag: String) {
    UNPARSEABLE("unparseable"),
    UNREGISTERED("unregistered"),
    INVALID_TIME("invalid_time"),
    STALE("stale")
}

/**
 * Meters recorded by the indicator processors. The real-time and backtest branches share them.
 */
class ProcessingMetrics(registry: MeterRegistry) {
    // Prometheus requires the same tag keys on every meter of a name, hence reason="none" here.
    val candlesProcessed: Counter =
        registry.counter("processing.candles.total", "type", "processed", "reason", "none")

    private val skippedByReason: Map<SkipReason, Counter> = SkipReason.entries.associateWith {
        registry.counter("processing.candles.total", "type", "skipped", "reason", it.tag)
    }

    /** Candle records that are not processed. Open-candle updates count here too. */
    fun skipped(reason: SkipReason): Counter = skippedByReason.getValue(reason)

    /** Places where candles are missing before the one being processed (one per break, not per candle). */
    val candleGaps: Counter = registry.counter("processing.candles.gaps")

    /** Every signal written to an enriched record, exits included. */
    val signalsGenerated: Counter = registry.counter("processing.signals.total")
    val processingTime: Timer = registry.timer("processing.candle.duration")
    val buySignals: Counter = registry.counter("processing.signals.generated", "signal", "BUY")
    val sellSignals: Counter = registry.counter("processing.signals.generated", "signal", "SELL")
}
