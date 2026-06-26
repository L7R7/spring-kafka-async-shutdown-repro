package com.l7r7.lab.repro;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.kafka.test.utils.ContainerTestUtils;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pure-Java reproduction: an async @KafkaListener returning CompletableFuture. No Kotlin,
 * no coroutines, proving the shutdown race is inherent to async listener return types.
 *
 * <p>The Spring context is created and closed by the test itself (rather than via
 * {@code @SpringBootTest}) so that {@code context.close()} models a real application
 * shutdown without fighting the test-context cache.
 */
class CompletableFutureShutdownRaceTest {

    static EmbeddedKafkaBroker broker;

    @BeforeAll
    static void startBroker() {
        broker = new EmbeddedKafkaKraftBroker(1, 1, CompletableFutureListener.TOPIC);
        broker.afterPropertiesSet();
    }

    @AfterAll
    static void stopBroker() {
        if (broker != null) {
            broker.destroy();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void inFlightAsyncWorkOutlivesContainerAndTouchesClosedResource() throws Exception {
        ConfigurableApplicationContext context =
                new SpringApplicationBuilder(ReproApplication.class)
                        .web(WebApplicationType.NONE)
                        .properties(
                                Map.of(
                                        "repro.listener", "cf",
                                        "spring.kafka.bootstrap-servers", broker.getBrokersAsString(),
                                        "spring.kafka.consumer.auto-offset-reset", "earliest"))
                        .run();
        try {
            // make sure the listener's consumer has joined and been assigned before sending
            for (MessageListenerContainer c :
                    context.getBean(KafkaListenerEndpointRegistry.class).getListenerContainers()) {
                ContainerTestUtils.waitForAssignment(c, 1);
            }

            KafkaTemplate<String, String> template = context.getBean(KafkaTemplate.class);
            template.send(CompletableFutureListener.TOPIC, "hello").get();

            // the listener's async work has started and is parked => it is "in flight"
            assertThat(CompletableFutureListener.started.await(20, TimeUnit.SECONDS)).isTrue();

            // real application shutdown: stops the Kafka listener container (high SmartLifecycle
            // phase), then destroys DownstreamResource during ordinary bean destruction.
            // It does NOT wait for / cancel the in-flight CompletableFuture.
            context.close();

            // resume the still-in-flight work; it now accesses the already-closed resource
            CompletableFutureListener.proceed.countDown();
            assertThat(CompletableFutureListener.done.await(20, TimeUnit.SECONDS)).isTrue();

            assertThat(CompletableFutureListener.resultError.get())
                    .as("in-flight CompletableFuture listener accessed the downstream resource after shutdown closed it")
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("state should be: open");
        } finally {
            CompletableFutureListener.proceed.countDown();
            if (context.isActive()) {
                context.close();
            }
        }
    }
}
