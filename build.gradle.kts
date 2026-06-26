plugins {
  kotlin("jvm") version "2.4.0"
  kotlin("plugin.spring") version "2.4.0"
  id("io.spring.dependency-management") version "1.1.7"
  id("org.springframework.boot") version "4.1.0"
  java
}

group = "com.l7r7.lab"
version = "0.0.1-SNAPSHOT"

java { toolchain { languageVersion = JavaLanguageVersion.of(17) } }

kotlin {
  jvmToolchain(17)
  compilerOptions { freeCompilerArgs.add("-Xjsr305=strict") }
}

repositories { mavenCentral() }

dependencies {
  // spring-boot-starter-kafka pulls in spring-kafka; coroutines-reactor enables suspend @KafkaListener
  implementation("org.springframework.boot:spring-boot-starter-kafka")
  implementation("org.jetbrains.kotlin:kotlin-reflect") // required by spring-kafka suspend support
  implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core")
  implementation("org.jetbrains.kotlinx:kotlinx-coroutines-reactor")

  testImplementation("org.springframework.boot:spring-boot-starter-test")
  testImplementation("org.springframework.kafka:spring-kafka-test")
  testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.withType<Test> { useJUnitPlatform() }
