package com.aegisops.runtime.async;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * 异步可观测与计费 Trace 管道（通过 Kafka agent.trace.events 解耦主链路统计与离线 Eval 采集）。
 */
@Component
public class TraceEventPipeline {

    private static final Logger log = LoggerFactory.getLogger(TraceEventPipeline.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final boolean kafkaEnabled;
    private final CopyOnWriteArrayList<AgentTraceEvent> collectedTraces = new CopyOnWriteArrayList<>();

    public TraceEventPipeline(
            ObjectProvider<KafkaTemplate<String, String>> kafkaTemplateProvider,
            ObjectMapper objectMapper,
            @Value("${aegis.kafka.enabled:false}") boolean kafkaEnabled
    ) {
        this.kafkaTemplate = kafkaTemplateProvider.getIfAvailable();
        this.objectMapper = objectMapper;
        this.kafkaEnabled = kafkaEnabled;
    }

    public void publish(AgentTraceEvent event) {
        if (!kafkaEnabled || kafkaTemplate == null) {
            collectedTraces.add(event);
            return;
        }
        try {
            String json = objectMapper.writeValueAsString(event);
            kafkaTemplate.send(KafkaTopics.TRACE_EVENTS, event.runId(), json);
        } catch (Exception ex) {
            log.warn("[TracePipeline] Failed to publish trace for run={}: {}", event.runId(), ex.getMessage());
        }
    }

    @KafkaListener(
            topics = KafkaTopics.TRACE_EVENTS,
            groupId = "${aegis.kafka.trace-group:aegis-trace-collector}",
            autoStartup = "${aegis.kafka.enabled:false}"
    )
    public void onTraceEvent(String payloadJson) {
        try {
            AgentTraceEvent evt = objectMapper.readValue(payloadJson, AgentTraceEvent.class);
            collectedTraces.add(evt);
            log.info("[TraceCollector] Collected trace run={} status={} tokens={} durationMs={}",
                    evt.runId(), evt.status(), evt.promptTokens() + evt.completionTokens(), evt.durationMs());
        } catch (Exception ex) {
            log.warn("[TracePipeline] Malformed trace event skipped: {}", ex.getMessage());
        }
    }

    public List<AgentTraceEvent> snapshotTraces() {
        return List.copyOf(collectedTraces);
    }

    public void clearTraces() {
        collectedTraces.clear();
    }
}
