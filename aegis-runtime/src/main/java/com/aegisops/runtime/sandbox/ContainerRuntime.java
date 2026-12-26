package com.aegisops.runtime.sandbox;

/**
 * 底层容器运行时抽象（生产实现为 DockerJavaContainerRuntime，单测/无 Docker 环境可替换为受控测试替身）。
 */
public interface ContainerRuntime {

    String createAndStartWarmContainer(SandboxSpec spec);

    void uploadTarToTmp(String containerId, byte[] tarBytes);

    SandboxExecutionResult execCommand(String containerId, String[] cmd, long timeoutMs, int maxOutputBytes);

    void forceRemoveContainer(String containerId);
}
