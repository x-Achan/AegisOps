package com.aegisops.runtime.async;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * 故障任务异步派发生产者（按 incident_fingerprint 分区投递至 agent.incident.dispatch）。
 */
@Component
public class IncidentDispatchProducer {

    private static final Logger log = LoggerFactory.getLogger(IncidentDispatchProducer.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final boolean kafkaEnabled;

    public IncidentDispatchProducer(
            ObjectProvider<KafkaTemplate<String, String>> kafkaTemplateProvider,
            @Value("${aegis.kafka.enabled:false}") boolean kafkaEnabled
    ) {
        this.kafkaTemplate = kafkaTemplateProvider.getIfAvailable();
        this.kafkaEnabled = kafkaEnabled;
    }

    public boolean dispatch(String fingerprint, String runId) {
        if (!kafkaEnabled || kafkaTemplate == null) {
            log.debug("[KafkaDispatch] Kafka disabled; skipping async dispatch for run={}", runId);
            return false;
        }
        kafkaTemplate.send(KafkaTopics.INCIDENT_DISPATCH, fingerprint, runId);
        log.info("[KafkaDispatch] Dispatched run={} key={} to {}", runId, fingerprint, KafkaTopics.INCIDENT_DISPATCH);
        return true;
    }
}
