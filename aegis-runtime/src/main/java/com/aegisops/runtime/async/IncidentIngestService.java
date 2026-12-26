package com.aegisops.runtime.async;

import com.aegisops.common.model.IncidentRequest;
import com.aegisops.runtime.engine.HybridAgentEngine;
import com.aegisops.runtime.governance.AlertStormAggregator;
import org.springframework.stereotype.Service;

/**
 * 生产级异步告警接入服务（串联两阶段 Redis 告警风暴聚合 -> MySQL 落盘 -> 确认 60s 窗口 -> Kafka 异步派发）。
 */
@Service
public class IncidentIngestService {

    public record IngestResult(
            boolean acceptedNewRun,
            String runId,
            String fingerprint,
            long mergedAlertCount,
            String streamUrl,
            String message
    ) {
    }

    private final AlertStormAggregator stormAggregator;
    private final HybridAgentEngine engine;
    private final IncidentDispatchProducer dispatchProducer;

    public IncidentIngestService(
            AlertStormAggregator stormAggregator,
            HybridAgentEngine engine,
            IncidentDispatchProducer dispatchProducer
    ) {
        this.stormAggregator = stormAggregator;
        this.engine = engine;
        this.dispatchProducer = dispatchProducer;
    }

    public IngestResult ingestAsync(IncidentRequest request) {
        String fp = request.fingerprint();
        AlertStormAggregator.AcquireResult acquired = stormAggregator.tryAcquirePending(fp);
        if (!acquired.isNew()) {
            String existingRunId = acquired.existingValue().startsWith("ACTIVE:")
                    ? acquired.existingValue().substring("ACTIVE:".length())
                    : null;
            return new IngestResult(
                    false, existingRunId, fp, acquired.mergedCount(),
                    existingRunId != null ? "/api/v1/runs/" + existingRunId + "/stream" : null,
                    "Merged into active alert-storm window"
            );
        }

        String runId;
        try {
            runId = engine.createRun(request);
            // 阶段二：MySQL 落库成功后才将 Redis 窗口续期至 60s
            stormAggregator.confirmActive(fp, acquired.pendingToken(), runId);
        } catch (RuntimeException ex) {
            // DB 写失败立即释放 PENDING 占位，防止静默吃单
            stormAggregator.releasePending(fp, acquired.pendingToken());
            throw ex;
        }

        boolean dispatched = dispatchProducer.dispatch(fp, runId);
        return new IngestResult(
                true, runId, fp, 1L,
                "/api/v1/runs/" + runId + "/stream",
                dispatched ? "Dispatched asynchronously to Kafka" : "Persisted to MySQL (Kafka disabled)"
        );
    }
}
