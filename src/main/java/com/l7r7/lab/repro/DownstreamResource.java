package com.l7r7.lab.repro;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.stereotype.Component;

/**
 * Stand-in for a reactive Mongo client / DataSource / HTTP client.
 *
 * It is an ORDINARY singleton (deliberately NOT a SmartLifecycle phase). Spring
 * therefore closes it during normal bean destruction, which runs AFTER the
 * SmartLifecycle stop sweep that stops the Kafka listener container. That is the
 * same ordering as a reactive MongoDB client in a real application.
 */
@Component
public class DownstreamResource implements DisposableBean {

  private static final Logger log = LoggerFactory.getLogger(DownstreamResource.class);

  private volatile boolean open = true;

  /** Mirrors a closed MongoDB client throwing IllegalStateException: "state should be: open". */
  public void use() {
    if (!open) {
      throw new IllegalStateException("state should be: open");
    }
  }

  @Override
  public void destroy() {
    open = false;
    log.info("DownstreamResource CLOSED (ordinary bean destruction)");
  }
}
