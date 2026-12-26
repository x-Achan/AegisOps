package com.aegisops.runtime.async;

public final class KafkaTopics {

    private KafkaTopics() {
    }

    /** 告警排查与恢复任务异步派发 Topic（按 incident_fingerprint 分区） */
    public static final String INCIDENT_DISPATCH = "agent.incident.dispatch";

    /** 全链路可观测、Token 计费归因与离线 Eval 事件管道 */
    public static final String TRACE_EVENTS = "agent.trace.events";
}
