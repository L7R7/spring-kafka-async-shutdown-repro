package com.l7r7.lab.repro;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "repro.listener", havingValue = "cf")
public class CompletableFutureListener {

  public static final String TOPIC = "cf-topic";
  private static final Logger log = LoggerFactory.getLogger(CompletableFutureListener.class);

  // test coordination: lets the test control the exact moment the work is "in flight"
  public static final CountDownLatch started = new CountDownLatch(1);
  public static final CountDownLatch proceed = new CountDownLatch(1);
  public static final CountDownLatch done = new CountDownLatch(1);
  public static final AtomicReference<Throwable> resultError = new AtomicReference<>();

  private final DownstreamResource resource;

  public CompletableFutureListener(DownstreamResource resource) {
    this.resource = resource;
  }

  @KafkaListener(topics = TOPIC, groupId = "cf")
  public CompletableFuture<Void> onMessage(String value) {
    log.info("CF listener received '{}', starting async work", value);
    return CompletableFuture.runAsync(() -> {
      started.countDown();
      await(proceed); // park here until the test has shut the context down
      try {
        resource.use(); // touch the downstream resource AFTER it has been closed
        log.info("CF listener used resource OK");
      } catch (Throwable t) {
        log.warn("CF listener failed using resource after shutdown: {}", t.toString());
        resultError.set(t);
        throw t;
      } finally {
        done.countDown();
      }
    });
  }

  private static void await(CountDownLatch latch) {
    try {
      latch.await();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
