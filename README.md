# spring-kafka async @KafkaListener shutdown race minimal reproduction

Minimal, self-contained reproduction of a shutdown race for **async `@KafkaListener`** methods
(`CompletableFuture`, `Mono`, or Kotlin `suspend` return types).

![Shutdown race timeline: the Kafka listener container stops first (high SmartLifecycle phase); in-flight async work is not bound to it, outlives the stop, and overlaps the downstream resource's close — any downstream access in that overlap fails.](spring-kafka-shutdown-race.png)

On application shutdown the Kafka listener container is stopped early (it is a `SmartLifecycle` bean with a high phase),
but the in-flight async work returned by the listener is not bound to the container's lifecycle. It keeps running and
can outlive the container stop, long enough to overlap the destruction of downstream beans (a reactive Mongo client, a
`DataSource`, an HTTP client, etc). When the in-flight work then touches such an already-closed resource it fails, e.g.
MongoDB's `IllegalStateException: state should be: open`, and the eventual ack runs against an already-closed consumer.

## Run

```bash
./gradlew test
```

Both tests **pass**: the assertion confirms the bug occurs (the in-flight work hit a closed resource on shutdown).

## What the tests show

`DownstreamResource` is a stand-in for a reactive Mongo client / `DataSource` / HTTP client: an ordinary singleton (
deliberately **not** a `SmartLifecycle` phase) closed during normal bean destruction, i.e. *after* the listener
container has stopped.

Each test:

1. sends one record and waits until the listener's async work has started and parked (it is now "in flight");
2. calls `context.close()`: this stops the Kafka listener container (high `SmartLifecycle` phase), then destroys
   `DownstreamResource`. It does **not** wait for or cancel the in-flight async work;
3. lets the in-flight work resume. It now calls `resource.use()` on the already-closed resource and gets
   `IllegalStateException("state should be: open")`.

Representative log sequence (identical for both listeners):

```
CF listener received 'hello' — starting async work
DownstreamResource CLOSED (ordinary bean destruction)
CF listener failed using resource after shutdown: java.lang.IllegalStateException: state should be: open
```

Two flavours, to show this is **not** Kotlin/coroutine-specific:

| Test                                       | Listener                                                           |
|--------------------------------------------|--------------------------------------------------------------------|
| `CompletableFutureShutdownRaceTest` (Java) | `CompletableFutureListener` — `CompletableFuture<Void>`, no Kotlin |
| `SuspendShutdownRaceTest` (Kotlin)         | `SuspendListener` — `suspend fun`                                  |

## Root cause pointer

`MessagingMessageListenerAdapter#handleResult` consumes the listener's `Mono` via `mono.toFuture()` and never retains
the resulting subscription/`Disposable`. The container therefore holds no handle to the in-flight work on stop: nothing
to await, nothing to cancel.

## Versions

* Spring Boot 4.1.0
* spring-kafka 4.1.0
* Kotlin 2.4.0
* JDK 25
* Gradle 9.6
