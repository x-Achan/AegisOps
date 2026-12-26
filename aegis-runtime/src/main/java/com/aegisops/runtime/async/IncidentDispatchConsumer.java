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

/**
 * Kafka Claim & Hand-off 异步消费者（遵循 Review D1 铁律）：
 * <p>
 * 绝对不在 Kafka Poll 专用平台线程中同步运行长达数分钟的 Agent 任务（避免触发 max.poll.interval.ms Rebalance 风暴）：
 * 1. 收到 runId 后立刻移交给本地虚拟线程执行器异步运行 engine.resume(runId)；
 * 2. 毫秒级立即执行 ack.acknowledge() 提交 Offset；
 * 3. 若移交后 Worker 宕机，由 MySQL agent_run.lease_expire_at + DurableReconciler 负责 At-Least-Once 兜底恢复。
 */
@Component
@ConditionalOnProperty(name = "aegis.kafka.enabled", havingValue = "true")
public class IncidentDispatchConsumer {

    private static final Logger log = LoggerFactory.getLogger(IncidentDispatchConsumer.class);

    private final HybridAgentEngine engine;
    private final ExecutorService ioVirtualExecutor;

    public IncidentDispatchConsumer(
            HybridAgentEngine engine,
            @Qualifier("ioVirtualExecutor") ExecutorService ioVirtualExecutor
    ) {
        this.engine = engine;
        this.ioVirtualExecutor = ioVirtualExecutor;
    }

    @KafkaListener(
            topics = KafkaTopics.INCIDENT_DISPATCH,
            groupId = "${aegis.kafka.dispatch-group:aegis-runtime-workers}",
            containerFactory = "manualAckKafkaListenerContainerFactory"
    )
    public void onDispatch(ConsumerRecord<String, String> record, Acknowledgment ack) {
        String runId = record.value();
        long pollThreadStart = System.nanoTime();

        ioVirtualExecutor.submit(() -> {
            try {
                engine.resume(runId);
            } catch (Exception ex) {
                log.error("[ClaimAndHandOff] Async execution error for run={}: {}", runId, ex.getMessage());
            }
        });

        // 毫秒级签收 Offset，绝不阻塞 Kafka Consumer Poll 心跳线程
        ack.acknowledge();
        long handOffUs = (System.nanoTime() - pollThreadStart) / 1000L;
        log.info("[ClaimAndHandOff] Handed off run={} partition={} offset={} in {} us",
                runId, record.partition(), record.offset(), handOffUs);
    }
}
