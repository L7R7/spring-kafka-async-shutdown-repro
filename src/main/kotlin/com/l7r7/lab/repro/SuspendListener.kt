package com.l7r7.lab.repro

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.stereotype.Component
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicReference

/**
 * A Kotlin suspend @KafkaListener (the exact shape from discussion #4506.). Same shutdown race as [CompletableFutureListener], just with a coroutine.
 */
@Component
@ConditionalOnProperty(name = ["repro.listener"], havingValue = "suspend")
class SuspendListener(private val resource: DownstreamResource) {

    companion object {
        const val TOPIC = "suspend-topic"
        private val log = LoggerFactory.getLogger(SuspendListener::class.java)

        // test coordination
        val started = CountDownLatch(1)
        val proceed = CountDownLatch(1)
        val done = CountDownLatch(1)
        val resultError = AtomicReference<Throwable?>()
    }

    @KafkaListener(topics = [TOPIC], groupId = "suspend")
    suspend fun onMessage(value: String) {
        log.info("suspend listener received '{}', suspending", value)
        started.countDown()
        withContext(Dispatchers.IO) { proceed.await() } // real suspension point; consumer thread returns
        try {
            resource.use() // touch the downstream resource AFTER it has been closed
            log.info("suspend listener used resource OK")
        } catch (t: Throwable) {
            log.warn("suspend listener failed using resource after shutdown: {}", t.toString())
            resultError.set(t)
            throw t
        } finally {
            done.countDown()
        }
    }
}
