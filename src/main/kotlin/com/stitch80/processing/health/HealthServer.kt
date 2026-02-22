package com.stitch80.processing.health

import com.stitch80.processing.config.HealthConfig
import io.ktor.http.*
import io.ktor.server.application.*
import io.ktor.server.cio.*
import io.ktor.server.engine.*
import io.ktor.server.response.*
import io.ktor.server.routing.*
import mu.KotlinLogging
import org.apache.kafka.streams.KafkaStreams

private val logger = KotlinLogging.logger {}

/**
 * Minimal Ktor CIO health endpoint for Kubernetes probes.
 *
 * GET /health   → 200 if Kafka Streams is RUNNING or REBALANCING, 503 otherwise
 * GET /ready    → 200 if Kafka Streams is RUNNING, 503 otherwise
 */
class HealthServer(
    private val config: HealthConfig,
    private val streams: KafkaStreams
) {
    private var server: ApplicationEngine? = null

    fun start() {
        try {
            server = embeddedServer(CIO, port = config.port) {
                routing {
                    get("/health") {
                        val state = streams.state()
                        if (state.isRunningOrRebalancing) {
                            call.respondText(
                                """{"status":"UP","state":"$state"}""",
                                ContentType.Application.Json,
                                HttpStatusCode.OK
                            )
                        } else {
                            call.respondText(
                                """{"status":"DOWN","state":"$state"}""",
                                ContentType.Application.Json,
                                HttpStatusCode.ServiceUnavailable
                            )
                        }
                    }

                    get("/ready") {
                        val state = streams.state()
                        if (state == KafkaStreams.State.RUNNING) {
                            call.respondText(
                                """{"status":"READY"}""",
                                ContentType.Application.Json,
                                HttpStatusCode.OK
                            )
                        } else {
                            call.respondText(
                                """{"status":"NOT_READY","state":"$state"}""",
                                ContentType.Application.Json,
                                HttpStatusCode.ServiceUnavailable
                            )
                        }
                    }
                }
            }.start(wait = false)

            logger.info { "Health server started on port ${config.port}" }
        } catch (e: Exception) {
            logger.warn(e) { "Failed to start health server on port ${config.port}. Continuing without health endpoint." }
        }
    }

    fun stop() {
        server?.stop(1000, 2000)
        logger.info { "Health server stopped" }
    }
}
