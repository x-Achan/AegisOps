package com.aegisops.runtime.async;

import com.aegisops.runtime.engine.HybridAgentEngine;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * Kafka Claim & Hand-off 异步消费者（遵循 Review D1 + P2-7 背压加固）：
 * 1. 通过 dispatchConcurrencySemaphore 限制单节点最大并发在途 Agent 数，保护 HikariCP 20 连接池不被突发消息冲垮；
 * 2. 拿到许可后毫秒级移交虚拟线程异步执行 engine.resume(runId)，立即 ack 提交 Offset 避免 max.poll.interval.ms Rebalance；
 * 3. 移交后宕机由 MySQL lease_expire_at + DurableReconciler 负责 At-Least-Once 恢复。
 */
@Component
@ConditionalOnProperty(name = "aegis.kafka.enabled", havingValue = "true")
public class IncidentDispatchConsumer {

    private static final Logger log = LoggerFactory.getLogger(IncidentDispatchConsumer.class);

    private final HybridAgentEngine engine;
    private final ExecutorService ioVirtualExecutor;
    private final Semaphore dispatchSemaphore;

    public IncidentDispatchConsumer(
            HybridAgentEngine engine,
            @Qualifier("ioVirtualExecutor") ExecutorService ioVirtualExecutor,
            @Qualifier("dispatchConcurrencySemaphore") Semaphore dispatchSemaphore
    ) {
        this.engine = engine;
        this.ioVirtualExecutor = ioVirtualExecutor;
        this.dispatchSemaphore = dispatchSemaphore;
    }

    @KafkaListener(
            topics = KafkaTopics.INCIDENT_DISPATCH,
            groupId = "${aegis.kafka.dispatch-group:aegis-runtime-workers}",
            containerFactory = "manualAckKafkaListenerContainerFactory"
    )
    public void onDispatch(ConsumerRecord<String, String> record, Acknowledgment ack) {
        String runId = record.value();
        long pollThreadStart = System.nanoTime();

        boolean acquired = false;
        try {
            // 有界等待背压门阀（最长等 2s 仍远小于 max.poll.interval.ms），平滑保护下游 DB 连接池
            acquired = dispatchSemaphore.tryAcquire(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        }

        if (!acquired) {
            // 节点已满载，不提交 Offset（稍后由本节点重试或 Reconciler 兜底），避免盲目堆积冲垮内存与 DB
            log.warn("[ClaimAndHandOff] Local worker bulkhead full; deferring dispatch for run={}", runId);
            return;
        }

        try {
            ioVirtualExecutor.submit(() -> {
                try {
                    engine.resume(runId);
                } catch (Exception ex) {
                    log.error("[ClaimAndHandOff] Async execution error for run={}: {}", runId, ex.getMessage());
                } finally {
                    dispatchSemaphore.release();
                }
            });
        } catch (RuntimeException ex) {
            dispatchSemaphore.release();
            throw ex;
        }

        ack.acknowledge();
        long handOffUs = (System.nanoTime() - pollThreadStart) / 1000L;
        log.info("[ClaimAndHandOff] Handed off run={} partition={} offset={} in {} us",
                runId, record.partition(), record.offset(), handOffUs);
    }
}
