package com.aegisops.runtime.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;

/**
 * 分层并发执行器配置（遵循两轮 Review 铁律）：
 * 1. 高 I/O 阻塞调用（LLM / MCP HTTP）使用 JDK 21 虚拟线程；
 * 2. 强制挂载 Semaphore 并发背压门阀，防止虚拟线程无限扇出打垮下游连接池。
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
}
