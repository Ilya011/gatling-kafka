plugins {
    kotlin("jvm") version "1.9.23"
    id("io.gatling.gradle") version "3.10.5"
}

group = "org.example"
version = "1.0-SNAPSHOT"

repositories {
    mavenCentral()
}

dependencies {
    gatling("io.gatling.highcharts:gatling-charts-highcharts:3.10.5")
    gatling("org.apache.kafka:kafka-clients:3.7.0")
    gatling("com.fasterxml.jackson.module:jackson-module-kotlin:2.17.0")
    gatling("io.prometheus:simpleclient:0.16.0")
    gatling("io.prometheus:simpleclient_httpserver:0.16.0")
}

kotlin {
    jvmToolchain(17)
}