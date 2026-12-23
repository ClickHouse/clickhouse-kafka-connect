import java.time.LocalDate
import java.time.format.DateTimeFormatter
import org.gradle.api.artifacts.component.ModuleComponentIdentifier
import org.gradle.api.tasks.testing.logging.TestExceptionFormat

plugins {
    `java-library`
    id("com.gradleup.shadow")
    id("com.diffplug.spotless")
}

group = "com.clickhouse.kafka"
version = file("VERSION").readText().trim()
description = "The official ClickHouse Apache Kafka Connect source connector."

repositories {
    mavenCentral()
    // the Schema Registry converters the integration tests round-trip records through; only
    // io.confluent, and not exclusively: some io.confluent modules (logredactor) are only on Central
    maven("https://packages.confluent.io/maven/") {
        content { includeGroup("io.confluent") }
    }
}

// client-v2 uses the maintained at.yawk.lz4 fork; kafka-clients declares the original
// org.lz4 artifact with the same capability. Pick the fork, as the root build does.
configurations.all {
    resolutionStrategy.capabilitiesResolution.withCapability("org.lz4:lz4-java") {
        val fork = candidates.firstOrNull {
            (it.id as? ModuleComponentIdentifier)?.group == "at.yawk.lz4"
        }
        if (fork != null) select(fork)
    }
}

dependencies {
    // Provided by the Connect worker at runtime.
    compileOnly(libs.kafka.source.connect.api)

    implementation(libs.jackson.databind)
    implementation(libs.clickhouse.client.v2.source)
    implementation(libs.failsafe)

    testImplementation(libs.kafka.source.connect.api)
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.withType<JavaCompile>().configureEach {
    options.release.set(11)
    options.encoding = "UTF-8"
    options.compilerArgs.addAll(listOf("-Xlint:all,-serial,-processing", "-Werror"))
}

val generateVersionFile = tasks.register("generateVersionFile") {
    val artifactVersion = project.version.toString()
    val outputDir = layout.buildDirectory.dir("generated/sources/version/java/main")
    inputs.property("version", artifactVersion)
    outputs.dir(outputDir)
    doLast {
        val file = outputDir.get().file("com/clickhouse/kafka/connect/source/Version.java").asFile
        file.parentFile.mkdirs()
        file.writeText(
            """
            package com.clickhouse.kafka.connect.source;

            final class Version {
                static final String ARTIFACT_VERSION = "$artifactVersion";

                private Version() {}
            }
            """.trimIndent() + "\n"
        )
    }
}

sourceSets.main {
    java.srcDir(generateVersionFile)
}

testing {
    suites {
        register<JvmTestSuite>("integrationTest") {
            useJUnitJupiter(libs.versions.junitJupiter.get())
            dependencies {
                implementation(project())
                implementation(libs.kafka.source.connect.api)
                implementation(libs.clickhouse.client.v2.source)
                implementation(libs.failsafe)
                implementation(libs.testcontainers.clickhouse)
                implementation(libs.testcontainers.kafka)
                implementation(libs.jackson.databind)
                implementation(libs.kafka.source.connect.json)
                implementation(libs.kafka.connect.avro.converter)
                implementation(libs.kafka.connect.json.schema.converter)
                implementation(libs.kafka.connect.protobuf.converter)
                // a worker gives converters its own kafka-clients, not Confluent's -ccs build
                implementation("org.apache.kafka:kafka-clients") {
                    version { strictly(libs.versions.kafkaSource.get()) }
                }
            }
            targets.all {
                testTask.configure {
                    // the long end-to-end runs have their own task, validationTest
                    useJUnitPlatform { excludeTags("validation") }
                    shouldRunAfter(tasks.test)
                    // the many-task gate counts millions of row identities in memory
                    maxHeapSize = "3g"
                    // the exactly-once tests run the connector in a real Connect worker
                    dependsOn(tasks.shadowJar)
                    systemProperty(
                        "source.plugin.jar",
                        tasks.shadowJar.get().archiveFile.get().asFile.absolutePath,
                    )
                    // the root integrationTest --tests <sink test> also runs this task
                    filter.isFailOnNoMatchingTests = false
                    System.getenv("CLICKHOUSE_VERSION")?.let { systemProperty("clickhouse.version", it) }
                }
            }
        }
    }
}

// Review repros: one test per bug found by the 2026-12 LLM review (each fails until its bug is fixed).
// Not part of `check`. They may use the unit and integration test helpers.
//   ./gradlew :source-connector:reproTest [--tests <class>]
testing {
    suites {
        register<JvmTestSuite>("reproTest") {
            useJUnitJupiter(libs.versions.junitJupiter.get())
            dependencies {
                implementation(project())
                implementation(libs.kafka.source.connect.api)
                implementation(libs.clickhouse.client.v2.source)
                implementation(libs.failsafe)
                implementation(libs.testcontainers.clickhouse)
                implementation(libs.testcontainers.kafka)
                implementation(libs.jackson.databind)
                implementation(libs.kafka.source.connect.json)
                implementation("org.apache.kafka:kafka-clients") {
                    version { strictly(libs.versions.kafkaSource.get()) }
                }
            }
            targets.all {
                testTask.configure {
                    maxHeapSize = "3g"
                    dependsOn(tasks.shadowJar)
                    systemProperty("source.plugin.jar", tasks.shadowJar.get().archiveFile.get().asFile.absolutePath)
                    filter.isFailOnNoMatchingTests = false
                    testLogging {
                        events("passed", "failed")
                        exceptionFormat = TestExceptionFormat.FULL
                    }
                    outputs.upToDateWhen { false }
                }
            }
        }
    }
}
sourceSets["reproTest"].apply {
    val helpers = sourceSets["test"].output + sourceSets["integrationTest"].output
    compileClasspath += helpers
    runtimeClasspath += helpers
}

// Gate G-F: the long end-to-end runs (crash matrix at 10M rows, injected faults, converters through
// the worker, an upgrade between two builds), tagged "validation" in the integrationTest sources.
//   ./gradlew :source-connector:validationTest [-Pvalidation.rows=N] [-Pvalidation.worker.heap=4g]
//       -Pupgrade.from.jar=<old plugin jar> -Pupgrade.to.jar=<new plugin jar>
val integrationTestSources = sourceSets["integrationTest"]
tasks.register<Test>("validationTest") {
    group = "verification"
    description = "Runs the end-to-end validation (tag 'validation'); takes an hour or more"
    testClassesDirs = integrationTestSources.output.classesDirs
    classpath = integrationTestSources.runtimeClasspath
    useJUnitPlatform { includeTags("validation") }
    shouldRunAfter(tasks.named("integrationTest"))
    // ten million row identities, packed, twice, plus the consumer
    maxHeapSize = (findProperty("validation.test.heap") ?: "4g").toString()
    dependsOn(tasks.shadowJar)
    systemProperty("source.plugin.jar", tasks.shadowJar.get().archiveFile.get().asFile.absolutePath)
    listOf("validation.rows", "validation.worker.heap", "upgrade.from.jar", "upgrade.to.jar")
        .forEach { key -> findProperty(key)?.let { systemProperty(key, it.toString()) } }
    System.getenv("CLICKHOUSE_VERSION")?.let { systemProperty("clickhouse.version", it) }
    // every scenario prints its counts and timings
    testLogging {
        events("passed", "failed", "skipped")
        showStandardStreams = true
        exceptionFormat = TestExceptionFormat.FULL
    }
    outputs.upToDateWhen { false }
}

tasks.test {
    useJUnitPlatform()
    // the docs pages are checked against the code, so a change to one reruns the tests
    inputs.file("docs/rules.md")
    inputs.file("docs/config.md")
    inputs.file("docs/runbook.md")
    // `./gradlew test --tests <sink test>` from the root also runs this task; no match here is fine.
    filter.isFailOnNoMatchingTests = false
    testLogging {
        events("failed")
        exceptionFormat = TestExceptionFormat.FULL
    }
}

tasks.shadowJar {
    archiveBaseName.set("clickhouse-kafka-connect-source")
    mergeServiceFiles()
    dependencies {
        exclude(dependency("org.apache.kafka:.*"))
        exclude(dependency("org.slf4j:.*"))
    }
}

// Confluent archive: the plugin directory for plugin.path or Confluent Hub, built locally.
// Named apart from the sink's tasks: an unqualified `./gradlew createConfluentArchive` (the sink's
// release workflows) runs a task of that name in every project.
val sourceArchiveName = "clickhouse-kafka-connect-source"
val prepareSourceConfluentArchive = tasks.register<Copy>("prepareSourceConfluentArchive") {
    group = "Confluent"
    description = "Prepares the source connector's Confluent archive directory"
    val manifestValues = mapOf(
        "version" to project.version.toString(),
        "releaseDate" to DateTimeFormatter.ISO_LOCAL_DATE.format(LocalDate.now()),
    )
    inputs.properties(manifestValues)
    destinationDir = layout.buildDirectory
        .dir("confluentArchive/$sourceArchiveName-${project.version}").get().asFile

    from("config/archive/manifest.json") {
        expand(manifestValues)
    }
    from(rootProject.file("config/archive/assets")) {
        into("assets")
    }
    from(tasks.shadowJar) {
        into("lib")
    }
    from(files("README.md", rootProject.file("LICENSE"))) {
        into("doc")
    }
    from("docs") {
        include("config.md", "rules.md", "runbook.md")
        into("doc/docs")
    }
}

tasks.register<Zip>("createSourceConfluentArchive") {
    group = "Confluent"
    description = "Creates the source connector's Confluent archive zip; never uploaded from here"
    dependsOn(prepareSourceConfluentArchive)
    from(layout.buildDirectory.dir("confluentArchive"))
    include("$sourceArchiveName-${project.version}/**")
    archiveFileName.set("$sourceArchiveName-${project.version}.zip")
    destinationDirectory.set(layout.buildDirectory.dir("confluent"))
}

spotless {
    java {
        target("src/**/*.java")
        googleJavaFormat().aosp()
        removeUnusedImports()
    }
}
