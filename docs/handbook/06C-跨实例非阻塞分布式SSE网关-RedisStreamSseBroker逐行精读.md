# 06C - 跨实例非阻塞分布式 SSE 网关：`RedisStreamSseBroker` 239 行逐行精读

> **所属卷**：第三卷 · MySQL 持久化内核、Redis 高阶治理与异步安全底座  
> **阅读难度**：★★★☆☆（彻底解决 AI 流式推送“跨实例 + 断网续传 + 防打爆连接池”三大痛点）  
> **前置阅读**：[06B-LLM双阶段TPM与RPM原子限流全源码拆解.md](./06B-LLM双阶段TPM与RPM原子限流全源码拆解.md)

---

## 本课源码定位导航表

| 涉及文件（相对仓库根目录） | 核心类 | 关键方法 | 起止行号 |
| :--- | :--- | :--- | :---: |
| `aegis-runtime/src/main/java/com/aegisops/runtime/sse/RedisStreamSseBroker.java` | 分布式 SSE 代理 | 构造器 / `publish()` / `readEventsAfter()` / `subscribe()` / `onMessage()` / `drainToSubscriber()` / `sendHeartbeatsAndFallbackDrain()` | L1–L239 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/controller/RunStreamController.java` | SSE HTTP 网关接口 | `streamRun()`（`Last-Event-ID` + `X-Accel-Buffering: no`） | L1–L48 |

---

## 一、零基础通识课：SSE 原始报文长什么样？为什么多实例下会彻底翻车？

### 1.1 SSE（Server-Sent Events）底层长啥样？
打开浏览器 F12 的 Network 面板看一条 SSE 连接，它其实就是一个**不断开、服务端持续往响应体里吐纯文本的普通 HTTP GET 响应**（`Content-Type: text/event-stream`）：
```text
HTTP/1.1 200 OK
Content-Type: text/event-stream;charset=UTF-8
Cache-Control: no-cache
X-Accel-Buffering: no

id: 1735200001001-0
event: TRIAGING_STARTED
data: {"service":"zhiguang-community","title":"Redis 热点失效"}

id: 1735200002350-0
event: LLM_TURN_COMPLETED
data: {"stepSeq":2,"replayed":false,"hasToolCalls":true,"tokens":342}

:heartbeat
```
- 每条事件用两个换行 `\n\n` 分隔；
- **`id:` 字段是浏览器原生的“断点记忆棒”**：如果用户进电梯断网了，3 秒后恢复网络，浏览器内置的 `EventSource` 会自动发起重连，并**自动在 HTTP 请求头里带上 `Last-Event-ID: 1735200001001-0`**！

### 1.2 从 V1 到 V3 的 3 代架构演进（每一步都是血泪踩坑！）

- **❌ V1 朴素单机版**：把 `SseEmitter` 存在本机 `ConcurrentHashMap<runId, SseEmitter>` 里直接推。
  - **怎么崩？**：集群有 2 台机器（节点 A 和节点 B）。浏览器连在 **节点 A** 看进度，但 Kafka 把任务分给了 **节点 B** 跑！节点 B 推消息时查自己内存 Map 根本没有这个浏览器，前端界面永远白屏！且一断网历史消息全丢！
- **⚠️ V2 常见半成品坑（阻塞读 Redis Streams）**：每个前端 SSE 连接过来，开一条线程循环跑 `redis.opsForStream().read(block=30s, ...)`（`XREAD BLOCK`）。
  - **怎么崩？**：Spring Boot 默认的 **Lettuce** 客户端底层用 Netty 复用 1 条共享连接处理所有普通命令；但一旦执行 `XREAD BLOCK` 这种阻塞命令，Lettuce **必须为每个连接单独独占一条底层 TCP 连接**！线上同时有 1000 个运维打开控制台，瞬间吃死 1000 条 Redis TCP 连接，直接把公司 Redis 集群打崩！
- **✅ V3 AegisOps 生产级解耦架构（数据面 Streams + 通知面单条 Pub/Sub）**：
  - **写路径**：`XADD aegis:sse:run:{runId} MAXLEN ~ 2000`（数据持久化 + 拿到全局严格递增 ID `ms-seq`）+ `PUBLISH aegis:sse:notify:{runId} entryId`（只发 20 字节极轻唤醒信号）；
  - **读路径**：**整台后端网关节点无论连着 10 个还是 5000 个浏览器，全进程只占 1 条共享 Redis Pub/Sub 连接**监听唤醒！收到唤醒后，立刻通过常规共享连接发**非阻塞 `XRANGE (lastSentId +`** 拉取增量推送！

---

## 二、完整源码逐行精读：`RedisStreamSseBroker.java`（全量 239 行逐段拆解）

### 2.1 初始化：全节点唯一共享 Pub/Sub 监听 + 15 秒心跳兜底（L49–L76）

```java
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
        // ① ★ 全网关节点仅创建这 1 个 RedisMessageListenerContainer（只占 1 条 Redis 连接！）
        //    使用 PatternTopic("aegis:sse:notify:*") 接收全集群所有 Run 的轻量唤醒信号
        this.pubSubContainer = new RedisMessageListenerContainer();
        this.pubSubContainer.setConnectionFactory(connectionFactory);
        this.pubSubContainer.addMessageListener(this, new PatternTopic(NOTIFY_PREFIX + "*"));
        this.pubSubContainer.afterPropertiesSet();
        this.pubSubContainer.start();

        // ② ★ 每 15 秒发送 SSE 注释心跳 (:heartbeat) 防止 Nginx/ELB 60s 空闲断连，
        //    同时顺手做一次 fallbackDrain（就算极端情况 Pub/Sub 丢了一次通知，15 秒内也能从 Stream 捞齐！）
        this.heartbeatExecutor.scheduleAtFixedRate(this::sendHeartbeatsAndFallbackDrain, 15, 15, TimeUnit.SECONDS);
    } else {
        this.pubSubContainer = null;
    }
}
```

---

### 2.2 写路径 `publish()`（L79–L100）与非阻塞增量读 `readEventsAfter()`（L105–L130）

```java
@Override
public String publish(String runId, long epoch, String eventType, String payloadJson) {
    if (!redisEnabled) return "noop-" + System.currentTimeMillis();
    String streamKey = STREAM_PREFIX + runId; // aegis:sse:run:{runId}
    Map<String, String> fields = new LinkedHashMap<>();
    fields.put("runId", runId);
    fields.put("epoch", String.valueOf(epoch));
    fields.put("type", eventType);
    fields.put("payload", payloadJson == null ? "{}" : payloadJson);

    // ① ★ XADD 持久化进 Redis Stream！
    //    maxlen(2000).approximateTrimming(true) 等价于 Redis 的 MAXLEN ~ 2000：
    //    ~ 表示近似裁剪（按 Radix Tree 宏节点整块释放），比精确裁剪快得多，同时严防单个异常 Run 无限撑爆 Redis 内存！
    RecordId recordId = redisTemplate.opsForStream().add(
            StreamRecords.string(fields).withStreamKey(streamKey),
            RedisStreamCommands.XAddOptions.maxlen(MAX_STREAM_LEN).approximateTrimming(true)
    );
    // ② 给整个 Stream 设置 24 小时 TTL，历史已结束任务自动回收零内存泄漏
    redisTemplate.expire(streamKey, Duration.ofHours(24));

    String entryId = recordId != null ? recordId.getValue() : "0-0";
    // ③ ★ 发 20 字节轻量 Pub/Sub 唤醒信号（注意：不传大 JSON！就算网络抖动丢了这条通知，完整数据仍稳稳躺在 Stream 里！）
    redisTemplate.convertAndSend(NOTIFY_PREFIX + runId, entryId);
    return entryId;
}

public List<SseEventMessage> readEventsAfter(String runId, String lastEventId) {
    if (!redisEnabled) return List.of();
    String streamKey = STREAM_PREFIX + runId;
    // ④ ★ 关键开区间查询：
    //    - 首次订阅（lastEventId 为空）-> Range.unbounded() 等价于 XRANGE key - +（从头拉全部历史）
    //    - 断线重连（带 Last-Event-ID）-> Range.Bound.exclusive(lastEventId) 等价于 XRANGE key (1735...-0 +
    //      小括号 "(" 表示严格大于 lastEventId（不包含已收过的那条！），天然去重零重复！
    Range<String> range = (lastEventId == null || lastEventId.isBlank())
            ? Range.unbounded()
            : Range.rightUnbounded(Range.Bound.exclusive(lastEventId));

    // ⑤ 非阻塞普通命令 XRANGE：复用 Lettuce 唯一共享连接，亚毫秒返回！
    List<MapRecord<String, Object, Object>> records = redisTemplate.opsForStream().range(streamKey, range);
    ...
}
```

---

### 2.3 订阅接入、实时唤醒与无 Pinning 推流：`subscribe()` / `onMessage()` / `drainToSubscriber()`（L135–L196）

```java
public SseEmitter subscribe(String runId, String lastEventId) {
    SseEmitter emitter = new SseEmitter(0L); // 0L = 服务端不主动超时断开，靠终态事件或客户端关闭释放
    ClientSubscription sub = new ClientSubscription(runId, emitter, lastEventId);

    // ① ★ 极其讲究的顺序：必须先注册进 subscribers Map，再去 drain 历史事件！
    //    思考：如果先 drain 历史、再注册进 Map，就在这两行中间新来了一条事件，Pub/Sub 通知找不到你 -> 丢事件！
    //    先注册再 drain：哪怕中间来了实时通知，两路并发进入 drainToSubscriber 也会被 ReentrantLock 串行去重！
    subscribers.computeIfAbsent(runId, k -> new CopyOnWriteArrayList<>()).add(sub);
    Runnable cleanup = () -> removeSubscription(runId, sub);
    emitter.onCompletion(cleanup);
    emitter.onTimeout(cleanup);
    emitter.onError(e -> cleanup.run());

    // ② 立刻用非阻塞 XRANGE 把 Last-Event-ID 之后漏掉的全部历史事件补发给前端！
    drainToSubscriber(sub);
    return emitter;
}

@Override
public void onMessage(Message message, byte[] pattern) {
    // ③ 收到 Redis Pub/Sub 唤醒，截取频道名后缀拿到 runId
    String channel = new String(message.getChannel(), StandardCharsets.UTF_8);
    if (!channel.startsWith(NOTIFY_PREFIX)) return;
    String runId = channel.substring(NOTIFY_PREFIX.length());
    CopyOnWriteArrayList<ClientSubscription> subs = subscribers.get(runId);
    if (subs == null || subs.isEmpty()) return; // 本机没连这个 Run 的浏览器？直接 O(1) 返回！
    for (ClientSubscription sub : subs) {
        drainToSubscriber(sub);
    }
}

private void drainToSubscriber(ClientSubscription sub) {
    // ④ ★ 每个前端连接一把独立的 ReentrantLock（绝不用 synchronized，坚守 JDK 21 防 Pinning 铁律！）
    //    确保同一条 SseEmitter 不会被并发同时写入导致 HTTP 分片交错乱码或重复发送！
    if (!sub.lock.tryLock()) {
        return;
    }
    try {
        List<SseEventMessage> delta = readEventsAfter(sub.runId, sub.lastSentEntryId);
        for (SseEventMessage evt : delta) {
            try {
                sub.emitter.send(SseEmitter.event()
                        .id(evt.entryId())          // 把 Redis Stream ID 写进 SSE id: 字段，浏览器自动记住它！
                        .name(evt.type())
                        .data(evt.payloadJson()));
                sub.lastSentEntryId = evt.entryId(); // 推进游标！
                // ⑤ 遇到三大终态事件（包括驳回/超时补发的 RUN_CANCELLED！），优雅关闭 SSE 流并清理内存引用！
                if ("RUN_COMPLETED".equals(evt.type()) || "RUN_FAILED".equals(evt.type()) || "RUN_CANCELLED".equals(evt.type())) {
                    sub.emitter.complete();
                    removeSubscription(sub.runId, sub);
                    break;
                }
            } catch (IOException ex) {
                // 前端关闭了浏览器标签页 -> 捕获 IOException 立刻摘除僵尸连接释放内存
                sub.emitter.completeWithError(ex);
                removeSubscription(sub.runId, sub);
                break;
            }
        }
    } finally {
        sub.lock.unlock();
    }
}
```

### 2.4 网关防 Nginx 缓冲暗坑：`RunStreamController.java`（L24–L39）
```java
@GetMapping(value = "/{runId}/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
public SseEmitter streamRun(
        @PathVariable String runId,
        @RequestHeader(value = "Last-Event-ID", required = false) String headerLastEventId,
        @RequestParam(value = "lastEventId", required = false) String queryLastEventId,
        HttpServletResponse response
) {
    // ★ 生产部署必踩坑：Nginx 默认开启 proxy_buffering，会攒满 4KB 响应才发给浏览器，导致流式推送彻底失效！
    response.setHeader("X-Accel-Buffering", "no");
    response.setHeader("Cache-Control", "no-cache");
    // 兼容浏览器原生 Header (Last-Event-ID) 与手工调试/Curl Query 参数 (?lastEventId=...)
    String resumeFrom = (headerLastEventId != null && !headerLastEventId.isBlank())
            ? headerLastEventId : queryLastEventId;
    return sseBroker.subscribe(runId, resumeFrom);
}
```

---

## 三、小白看源码必卡 5 问（FAQ）

1. **Q：Redis Stream 自动生成的 `entryId`（如 `1735200001001-0`）有什么含义？为什么它能直接当 SSE 的 `Last-Event-ID`？**  
   **A**：Redis Stream 的 Entry ID 格式是 `<当前毫秒时间戳>-<同毫秒内自增序号>`，由 Redis 单线程引擎保证**全局严格单调递增且永不重复**！直接拿它当 SSE `id:`，既天然有序又零额外发号器成本，完美匹配 `XRANGE (lastEventId +` 的区间增量查询！

2. **Q：为什么 `ClientSubscription.lastSentEntryId` 加了 `volatile` 修饰（L230）？**  
   **A**：因为推流操作可能由多个不同线程交替执行（Tomcat 初始订阅线程、Redis Pub/Sub 回调线程、15 秒心跳线程），虽然有 `ReentrantLock` 保证互斥与 happens-before 可见性，加 `volatile` 更明确地声明了该游标字段的跨线程可见语义。

3. **Q：如果 `drainToSubscriber` 里 `sub.lock.tryLock()` 返回 `false`（刚好另一个线程正在推上一条，还没来得及解锁，最新的一条唤醒来了被跳过），那这条最新事件岂不是要等 15 秒心跳才能推到？**  
   **A**：**眼力极毒！** 这正是我们在“当前短板”里坦诚标注的一个微秒级边界：如果线程 A 刚执行完 `XRANGE` 准备去 `unlock()` 的微秒内，新事件进来触发线程 B 调 `tryLock()` 返回 `false`，这条新事件就需要等下一条事件或 15s 心跳补拉。改进方法极其简单：在 `ClientSubscription` 里加一个 `AtomicBoolean dirty`，`tryLock()` 失败置 `dirty=true`，解锁前发现 `dirty==true` 再循环 drain 一遍即可 0 延迟闭合！

4. **Q：为什么 `subscribers` 的值用 `CopyOnWriteArrayList`？**  
   **A**：同一个 `runId` 通常只有 1~3 个值班 SRE 浏览器在看（极低写频：仅建连/断连修改；高频读：每次事件唤醒遍历推送），`CopyOnWriteArrayList` 读遍历完全无锁且绝不抛 `ConcurrentModificationException`！

5. **Q：怎么验证跨实例 SSE 真的零丢失？**  
   **A**：看 `BenchmarkAndChaosSuiteTest#exp6`（20 并发 Run，每个推 5 条事件，模拟前端收到第 2 条后强行断网切换到另一实例重连）：实测补发 **`60/60`（丢失率 0.0%）**，非阻塞 `XRANGE` 补发 P95 延迟 **`< 1ms`**！

---

## 四、IDEA 逐行 Debug 作业 + 面试升华

### 动手 Debug 实操
打开 `BenchmarkAndChaosSuiteTest.java`，在 `RedisStreamSseBroker.java:89`（`XADD`）和 `RedisStreamSseBroker.java:108`（开区间 `Range.Bound.exclusive`）打断点，Debug 运行 `exp6_crossInstanceSseReconnectZeroLossAndLatency`（L394），亲眼核对传入第 2 条事件的 `entryId` 后，Redis 精准吐出第 3、4、5 条事件！

### ⚠️ 当前短板
- 万级并发多网关部署时 `PatternTopic("aegis:sse:notify:*")` 会产生跨节点无效广播噪音；
- `tryLock()` 极微秒竞争失败未加 `dirty` 标志立即二刷，靠下一次事件或 15s 心跳兜底。

### 📌 生产延伸
- 网关层改为按本机实际订阅的 `runId` 动态 `SUBSCRIBE / UNSUBSCRIBE` 精确频道消除跨节点广播；为 `ClientSubscription` 补充 `AtomicBoolean pendingDrain` 实现 0 延迟二刷。

### 💬 一句话面试话术
> **“跨实例分布式 SSE 最大的坑是给每个前端连接开 Redis `XREAD BLOCK` 会瞬间吃光 Lettuce 独占 TCP 连接；我们把数据面和通知面解耦——写路径 `XADD MAXLEN ~ 2000` 持久化并拿单调递增 Entry ID + 20B 轻量 `PUBLISH` 唤醒，整台网关无论连几千个浏览器都只占 1 条共享 Pub/Sub 连接，收到唤醒后用非阻塞开区间 `XRANGE (lastSentId +` 增量拉取并由单连接 `ReentrantLock` 串行推流，配合 `X-Accel-Buffering: no` 破除 Nginx 缓冲，20 并发断网续传丢失率 0%、P95 < 1ms。”**
