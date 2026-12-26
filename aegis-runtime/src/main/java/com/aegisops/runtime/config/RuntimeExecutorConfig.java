package com.aegisops.runtime.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;

/**
 * 分层并发执行器与舱壁背压配置（遵循两轮 Review 铁律 + P2-7 加固）：
 * 1. ioVirtualExecutor：JDK 21 虚拟线程扛高 I/O 阻塞（LLM / MCP HTTP）；
 * 2. ioConcurrencySemaphore：限制单节点同时在途的外部 I/O 调用上限；
 * 3. dispatchConcurrencySemaphore：限制 Kafka Claim & Hand-off 同时在途的 Agent 任务数，防止突发万条消息冲垮 HikariCP 连接池。
 */
@Configuration
public class RuntimeExecutorConfig {

    @Bean(name = "ioVirtualExecutor", destroyMethod = "close")
    public ExecutorService ioVirtualExecutor() {
        return Executors.newVirtualThreadPerTaskExecutor();
    }

    @Bean(name = "ioConcurrencySemaphore")
    public Semaphore ioConcurrencySemaphore(
            @Value("${aegis.runtime.max-concurrent-io-calls:64}") int maxConcurrentIoCalls
    ) {
        return new Semaphore(maxConcurrentIoCalls, true);
    }

    @Bean(name = "dispatchConcurrencySemaphore")
    public Semaphore dispatchConcurrencySemaphore(
            @Value("${aegis.runtime.max-concurrent-dispatches:32}") int maxConcurrentDispatches
    ) {
        return new Semaphore(maxConcurrentDispatches, true);
    }
}
