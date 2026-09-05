plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.avro)
    application
}

group = "com.stitch80"
version = "1.0.0-SNAPSHOT"

repositories {
    mavenCentral()
    maven("https://packages.confluent.io/maven/")
}

// Force Kafka client version — Confluent 7.6.0 transitively pulls kafka-clients:7.6.0-ccs
// (based on Kafka 3.6.x) which conflicts with kafka-streams:3.9.1
configurations.all {
    resolutionStrategy {
        force("org.apache.kafka:kafka-clients:3.9.1")
    }
}

dependencies {
    // Kafka Streams
    implementation(libs.kafka.clients)
    implementation(libs.kafka.streams)

    // Avro + Schema Registry
    implementation(libs.avro)
    implementation(libs.confluent.avro.serializer)
    implementation(libs.confluent.avro.serde)

    // Serialization
    implementation(libs.jackson.kotlin)
    implementation(libs.jackson.databind)

    // Configuration
    implementation(libs.typesafe.config)

    // Logging
    implementation(libs.logback)
    implementation(libs.kotlin.logging)

    // Coroutines (for health server)
    implementation(libs.coroutines.core)

    // Metrics
    implementation(libs.micrometer.core)
    implementation(libs.micrometer.prometheus)

    // Health endpoint (minimal Ktor)
    implementation(libs.ktor.server.core)
    implementation(libs.ktor.server.cio)

    // Testing
    testImplementation(libs.kafka.streams.test)
    testImplementation(libs.junit.api)
    testImplementation(libs.mockk)
    testImplementation(libs.assertj)

    // Database (backtest integration tests)
    testImplementation("org.postgresql:postgresql:42.7.4")

    // Runtime-only
    testRuntimeOnly(libs.junit.engine)
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

kotlin {
    jvmToolchain(21)
}

application {
    mainClass.set("com.stitch80.processing.MainKt")

    // Heap ceiling. RocksDB sits *outside* this — each stream task holds a store instance
    // with a 50 MB block cache plus write buffers, so budget ~300-400 MB off-heap on top
    // and expect process RSS near 1.2 GB.
    // Override without rebuilding: JAVA_OPTS="-Xmx1g" bin/trading-data-processing-core
    applicationDefaultJvmArgs = listOf(
        "-Xmx768m",
        "-XX:MaxMetaspaceSize=256m"
    )
}

avro {
    setCreateSetters(false)
    setFieldVisibility("PRIVATE")
}

tasks.withType<Test> {
    useJUnitPlatform()
}
