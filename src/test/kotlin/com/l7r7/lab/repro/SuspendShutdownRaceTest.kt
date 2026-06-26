package com.l7r7.lab.repro

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.springframework.boot.WebApplicationType
import org.springframework.boot.builder.SpringApplicationBuilder
import org.springframework.context.ConfigurableApplicationContext
import org.springframework.kafka.config.KafkaListenerEndpointRegistry
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.test.EmbeddedKafkaBroker
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker
import org.springframework.kafka.test.utils.ContainerTestUtils
import java.util.concurrent.TimeUnit

/**
 * The discussion #4506 shape: a Kotlin suspend @KafkaListener. Same shutdown race as the
 * Java CompletableFuture reproduction. The context is created and closed by the test itself
 * so that close() models a real application shutdown.
 */
class SuspendShutdownRaceTest {

  companion object {
    private lateinit var broker: EmbeddedKafkaBroker

    @BeforeAll
    @JvmStatic
    fun startBroker() {
      broker = EmbeddedKafkaKraftBroker(1, 1, SuspendListener.TOPIC)
      broker.afterPropertiesSet()
    }

    @AfterAll
    @JvmStatic
    fun stopBroker() {
      broker.destroy()
    }
  }

  @Test
  fun `in-flight suspend listener outlives container and touches closed resource`() {
    val context: ConfigurableApplicationContext =
      SpringApplicationBuilder(ReproApplication::class.java)
        .web(WebApplicationType.NONE)
        .properties(
          mapOf(
            "repro.listener" to "suspend",
            "spring.kafka.bootstrap-servers" to broker.brokersAsString,
            "spring.kafka.consumer.auto-offset-reset" to "earliest",
          ),
        )
        .run()
    try {
      // make sure the listener's consumer has joined and been assigned before sending
      context.getBean(KafkaListenerEndpointRegistry::class.java).listenerContainers.forEach {
        ContainerTestUtils.waitForAssignment(it, 1)
      }

      @Suppress("UNCHECKED_CAST")
      val template = context.getBean(KafkaTemplate::class.java) as KafkaTemplate<String, String>
      template.send(SuspendListener.TOPIC, "hello").get()

      // the listener has suspended => it is "in flight"
      assertThat(SuspendListener.started.await(20, TimeUnit.SECONDS)).isTrue()

      // real application shutdown: stops the container (high SmartLifecycle phase), then
      // destroys DownstreamResource. Does NOT cancel/await the coroutine.
      context.close()

      // resume the coroutine; it now accesses the already-closed resource
      SuspendListener.proceed.countDown()
      assertThat(SuspendListener.done.await(20, TimeUnit.SECONDS)).isTrue()

      assertThat(SuspendListener.resultError.get())
        .`as`("in-flight suspend listener accessed the downstream resource after shutdown closed it")
        .isInstanceOf(IllegalStateException::class.java)
        .hasMessage("state should be: open")
    } finally {
      SuspendListener.proceed.countDown()
      if (context.isActive) context.close()
    }
  }
}
