package com.stitch80.processing.metrics

import com.stitch80.processing.config.MetricsConfig
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.Timer
import io.micrometer.core.instrument.binder.jvm.*
import io.micrometer.core.instrument.binder.system.ProcessorMetrics
import io.micrometer.core.instrument.binder.system.UptimeMetrics
import io.micrometer.prometheusmetrics.PrometheusConfig
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry
import io.ktor.http.*
import io.ktor.server.application.*
import io.ktor.server.cio.*
import io.ktor.server.engine.*
import io.ktor.server.response.*
import io.ktor.server.routing.*
import mu.KotlinLogging

private val logger = KotlinLogging.logger {}

/**
 * Prometheus metrics server exposing application metrics on /metrics endpoint.
 */
class MetricsServer(private val config: MetricsConfig) {
    private var server: ApplicationEngine? = null

    val registry = PrometheusMeterRegistry(PrometheusConfig.DEFAULT)

    // Application metrics
    val candlesProcessed: Counter = registry.counter("processing.candles.total", "type", "processed")
    val candlesSkipped: Counter = registry.counter("processing.candles.total", "type", "skipped")
    val signalsGenerated: Counter = registry.counter("processing.signals.total")
    val processingTime: Timer = registry.timer("processing.candle.duration")
    val buySignals: Counter = registry.counter("processing.signals.generated", "signal", "BUY")
    val sellSignals: Counter = registry.counter("processing.signals.generated", "signal", "SELL")

    // Signals that passed the HTF veto unfiltered because the higher-TF state was absent.
    // A sustained non-zero rate means the veto is silently disabled (co-partitioning drift).
    val htfVetoMissingState: Counter = registry.counter("processing.htf_veto.missing_state")

    // Candles for a (symbol, interval) absent from -- or disabled in -- the instrument registry.
    // Incremented regardless of registry.enforce-membership; only enforcement actually drops the
    // candle. This is the production signal needed to size the blast radius BEFORE enabling
    // enforce-membership, since that flag makes unregistered candles vanish with no other trace.
    val unknownSymbolCounter: Counter = registry.counter("processing.registry.unknown_symbol")

    // A registry strategyOverrides value that failed to parse as HOCON/JSON, or parsed fine but
    // produced a wrong-typed EmaWaveConfig field. The instrument falls back to HOCON defaults for
    // that lookup; this counter is the only production signal that a registry row needs fixing.
    val malformedOverrideCounter: Counter = registry.counter("processing.registry.malformed_override")

    init {
        // JVM binders
        JvmMemoryMetrics().bindTo(registry)       // heap + non-heap pools
        JvmGcMetrics().bindTo(registry)           // GC pause duration + count
        JvmHeapPressureMetrics().bindTo(registry) // GC overhead ratio
        JvmThreadMetrics().bindTo(registry)       // live, daemon, peak threads
        ClassLoaderMetrics().bindTo(registry)     // loaded / unloaded classes

        // System binders
        ProcessorMetrics().bindTo(registry)       // process CPU usage, system CPU usage
        UptimeMetrics().bindTo(registry)          // process uptime + start time
    }

    fun start() {
        if (!config.enabled) {
            logger.info { "Metrics server disabled" }
            return
        }

        try {
            server = embeddedServer(CIO, port = config.port) {
                routing {
                    get("/metrics") {
                        call.respondText(
                            registry.scrape(),
                            ContentType.parse("text/plain; version=0.0.4"),
                            HttpStatusCode.OK
                        )
                    }
                }
            }.start(wait = false)

            logger.info { "Metrics server started on port ${config.port}" }
        } catch (e: Exception) {
            logger.warn(e) { "Failed to start metrics server on port ${config.port}. Continuing without metrics endpoint." }
        }
    }

    fun stop() {
        server?.stop(1000, 2000)
        logger.info { "Metrics server stopped" }
    }
}
