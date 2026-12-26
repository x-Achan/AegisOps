package com.aegisops.runtime.sse;

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.RedisStreamCommands;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.PatternTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 跨实例非阻塞分布式 SSE 代理（遵循 Review D2 架构铁律）：
 * <p>
 * 彻底杜绝“1 个前端 SSE 连接占用 1 条 Redis XREAD BLOCK 连接”的 Lettuce 共享连接池耗尽灾难：
 * - 写路径：XADD sse:run:{runId} MAXLEN ~ 2000（持久化 + 严格递增 ID）+ PUBLISH sse:notify:{runId}（20B 轻量唤醒）；
 * - 读路径：全网关节点仅复用 1 条共享 Pub/Sub 监听连接；收到唤醒后用非阻塞 XRANGE (lastSentId + 拉取增量并去重推送；
 * - 断线重连：前端携带标准 Last-Event-ID，先用非阻塞 XRANGE 精准补发断点之后全部缺失事件，再无缝衔接实时流。
 */
@Component
public class RedisStreamSseBroker implements SseEventPublisher, MessageListener {

    private static final Logger log = LoggerFactory.getLogger(RedisStreamSseBroker.class);
    private static final String STREAM_PREFIX = "aegis:sse:run:";
    private static final String NOTIFY_PREFIX = "aegis:sse:notify:";
    private static final long MAX_STREAM_LEN = 2000L;

    private final StringRedisTemplate redisTemplate;
    private final boolean redisEnabled;
    private final RedisMessageListenerContainer pubSubContainer;
    private final ConcurrentHashMap<String, CopyOnWriteArrayList<ClientSubscription>> subscribers = new ConcurrentHashMap<>();
    private final ScheduledExecutorService heartbeatExecutor;

    public RedisStreamSseBroker(
            StringRedisTemplate redisTemplate,
            RedisConnectionFactory connectionFactory,
            @Value("${aegis.redis.enabled:true}") boolean redisEnabled
    ) {
        this.redisTemplate = redisTemplate;
        this.redisEnabled = redisEnabled;
        this.heartbeatExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "aegis-sse-heartbeat");
            t.setDaemon(true);
            return t;
        });

        if (redisEnabled) {
            this.pubSubContainer = new RedisMessageListenerContainer();
            this.pubSubContainer.setConnectionFactory(connectionFactory);
            this.pubSubContainer.addMessageListener(this, new PatternTopic(NOTIFY_PREFIX + "*"));
            this.pubSubContainer.afterPropertiesSet();
            this.pubSubContainer.start();
            this.heartbeatExecutor.scheduleAtFixedRate(this::sendHeartbeatsAndFallbackDrain, 15, 15, TimeUnit.SECONDS);
        } else {
            this.pubSubContainer = null;
        }
    }

    @Override
    public String publish(String runId, long epoch, String eventType, String payloadJson) {
        if (!redisEnabled) {
            return "noop-" + System.currentTimeMillis();
        }
        String streamKey = STREAM_PREFIX + runId;
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("runId", runId);
        fields.put("epoch", String.valueOf(epoch));
        fields.put("type", eventType);
        fields.put("payload", payloadJson == null ? "{}" : payloadJson);

        RecordId recordId = redisTemplate.opsForStream().add(
                StreamRecords.string(fields).withStreamKey(streamKey),
                RedisStreamCommands.XAddOptions.maxlen(MAX_STREAM_LEN).approximateTrimming(true)
        );
        redisTemplate.expire(streamKey, Duration.ofHours(24));

        String entryId = recordId != null ? recordId.getValue() : "0-0";
        // 轻量 Pub/Sub 仅做唤醒信号，绝不承载完整数据（数据持久化真相源在 Redis Stream）
        redisTemplate.convertAndSend(NOTIFY_PREFIX + runId, entryId);
        return entryId;
    }

    /**
     * 非阻塞查询指定断点之后的全部缺失事件（供断线续传测试与网关补发共用）。
     */
    public List<SseEventMessage> readEventsAfter(String runId, String lastEventId) {
        if (!redisEnabled) {
            return List.of();
        }
        String streamKey = STREAM_PREFIX + runId;
        Range<String> range = (lastEventId == null || lastEventId.isBlank())
                ? Range.unbounded()
                : Range.rightUnbounded(Range.Bound.exclusive(lastEventId));

        List<MapRecord<String, Object, Object>> records = redisTemplate.opsForStream().range(streamKey, range);
        if (records == null || records.isEmpty()) {
            return List.of();
        }
        List<SseEventMessage> result = new ArrayList<>(records.size());
        for (MapRecord<String, Object, Object> rec : records) {
            Map<Object, Object> v = rec.getValue();
            result.add(new SseEventMessage(
                    rec.getId().getValue(),
                    String.valueOf(v.getOrDefault("runId", runId)),
                    Long.parseLong(String.valueOf(v.getOrDefault("epoch", "0"))),
                    String.valueOf(v.getOrDefault("type", "EVENT")),
                    String.valueOf(v.getOrDefault("payload", "{}"))
            ));
        }
        return result;
    }

    /**
     * 前端建立/重连 SSE 流式订阅（支持标准 Last-Event-ID 断点续传）。
     */
    public SseEmitter subscribe(String runId, String lastEventId) {
        SseEmitter emitter = new SseEmitter(0L);
        ClientSubscription sub = new ClientSubscription(runId, emitter, lastEventId);

        subscribers.computeIfAbsent(runId, k -> new CopyOnWriteArrayList<>()).add(sub);
        Runnable cleanup = () -> removeSubscription(runId, sub);
        emitter.onCompletion(cleanup);
        emitter.onTimeout(cleanup);
        emitter.onError(e -> cleanup.run());

        // 1. 立即用非阻塞 XRANGE 补发 Last-Event-ID 之后的全部历史事件
        drainToSubscriber(sub);
        return emitter;
    }

    @Override
    public void onMessage(Message message, byte[] pattern) {
        String channel = new String(message.getChannel(), StandardCharsets.UTF_8);
        if (!channel.startsWith(NOTIFY_PREFIX)) {
            return;
        }
        String runId = channel.substring(NOTIFY_PREFIX.length());
        CopyOnWriteArrayList<ClientSubscription> subs = subscribers.get(runId);
        if (subs == null || subs.isEmpty()) {
            return;
        }
        for (ClientSubscription sub : subs) {
            drainToSubscriber(sub);
        }
    }

    private void drainToSubscriber(ClientSubscription sub) {
        if (!sub.lock.tryLock()) {
            return;
        }
        try {
            List<SseEventMessage> delta = readEventsAfter(sub.runId, sub.lastSentEntryId);
            for (SseEventMessage evt : delta) {
                try {
                    sub.emitter.send(SseEmitter.event()
                            .id(evt.entryId())
                            .name(evt.type())
                            .data(evt.payloadJson()));
                    sub.lastSentEntryId = evt.entryId();
                    if ("RUN_COMPLETED".equals(evt.type()) || "RUN_FAILED".equals(evt.type()) || "RUN_CANCELLED".equals(evt.type())) {
                        sub.emitter.complete();
                        removeSubscription(sub.runId, sub);
                        break;
                    }
                } catch (IOException ex) {
                    sub.emitter.completeWithError(ex);
                    removeSubscription(sub.runId, sub);
                    break;
                }
            }
        } finally {
            sub.lock.unlock();
        }
    }

    private void sendHeartbeatsAndFallbackDrain() {
        for (Map.Entry<String, CopyOnWriteArrayList<ClientSubscription>> entry : subscribers.entrySet()) {
            for (ClientSubscription sub : entry.getValue()) {
                drainToSubscriber(sub);
                if (sub.lock.tryLock()) {
                    try {
                        sub.emitter.send(SseEmitter.event().comment("heartbeat"));
                    } catch (IOException ex) {
                        removeSubscription(entry.getKey(), sub);
                    } finally {
                        sub.lock.unlock();
                    }
                }
            }
        }
    }

    private void removeSubscription(String runId, ClientSubscription sub) {
        CopyOnWriteArrayList<ClientSubscription> list = subscribers.get(runId);
        if (list != null) {
            list.remove(sub);
            if (list.isEmpty()) {
                subscribers.remove(runId, list);
            }
        }
    }

    @PreDestroy
    public void shutdown() {
        heartbeatExecutor.shutdownNow();
        if (pubSubContainer != null) {
            pubSubContainer.stop();
        }
    }

    private static final class ClientSubscription {
        final String runId;
        final SseEmitter emitter;
        final ReentrantLock lock = new ReentrantLock(); // Java 21 避免 synchronized pinning
        volatile String lastSentEntryId;

        ClientSubscription(String runId, SseEmitter emitter, String initialLastEventId) {
            this.runId = runId;
            this.emitter = emitter;
            this.lastSentEntryId = initialLastEventId;
        }
    }
}
