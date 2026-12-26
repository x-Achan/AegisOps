package com.aegisops.runtime.sandbox;

import com.github.dockerjava.api.DockerClient;
import com.github.dockerjava.api.async.ResultCallback;
import com.github.dockerjava.api.command.CreateContainerResponse;
import com.github.dockerjava.api.command.ExecCreateCmdResponse;
import com.github.dockerjava.api.command.InspectExecResponse;
import com.github.dockerjava.api.model.Capability;
import com.github.dockerjava.api.model.Frame;
import com.github.dockerjava.api.model.HostConfig;
import com.github.dockerjava.api.model.StreamType;
import com.github.dockerjava.core.DefaultDockerClientConfig;
import com.github.dockerjava.core.DockerClientImpl;
import com.github.dockerjava.httpclient5.ApacheDockerHttpClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 基于 docker-java 的真实 Docker Engine 零信任沙箱运行时。
 */
@Component
public class DockerJavaContainerRuntime implements ContainerRuntime {

    private final boolean dockerEnabled;
    private final ReentrantLock initLock = new ReentrantLock();
    private volatile DockerClient dockerClient;

    public DockerJavaContainerRuntime(@Value("${aegis.sandbox.docker-enabled:false}") boolean dockerEnabled) {
        this.dockerEnabled = dockerEnabled;
    }

    private DockerClient client() {
        if (!dockerEnabled) {
            throw new IllegalStateException("Docker sandbox is disabled (set aegis.sandbox.docker-enabled=true to enable)");
        }
        if (dockerClient == null) {
            initLock.lock();
            try {
                if (dockerClient == null) {
                    DefaultDockerClientConfig config = DefaultDockerClientConfig.createDefaultConfigBuilder().build();
                    ApacheDockerHttpClient httpClient = new ApacheDockerHttpClient.Builder()
                            .dockerHost(config.getDockerHost())
                            .sslConfig(config.getSSLConfig())
                            .maxConnections(32)
                            .connectionTimeout(Duration.ofSeconds(5))
                            .responseTimeout(Duration.ofSeconds(30))
                            .build();
                    dockerClient = DockerClientImpl.getInstance(config, httpClient);
                }
            } finally {
                initLock.unlock();
            }
        }
        return dockerClient;
    }

    @Override
    public String createAndStartWarmContainer(SandboxSpec spec) {
        HostConfig hostConfig = HostConfig.newHostConfig()
                .withNetworkMode(spec.networkMode())
                .withReadonlyRootfs(spec.readonlyRootfs())
                .withTmpFs(Map.of("/tmp", spec.tmpfsOptions()))
                .withPidsLimit(spec.pidsLimit())
                .withMemory(spec.memoryBytes())
                .withNanoCPUs(spec.nanoCpus());
        if (spec.dropAllCapabilities()) {
            hostConfig.withCapDrop(Capability.ALL);
        }

        CreateContainerResponse created = client().createContainerCmd(spec.image())
                .withHostConfig(hostConfig)
                .withUser(spec.user())
                .withWorkingDir("/tmp")
                .withCmd("sleep", "300")
                .exec();
        client().startContainerCmd(created.getId()).exec();
        return created.getId();
    }

    @Override
    public void uploadTarToTmp(String containerId, byte[] tarBytes) {
        client().copyArchiveToContainerCmd(containerId)
                .withTarInputStream(new ByteArrayInputStream(tarBytes))
                .withRemotePath("/tmp")
                .exec();
    }

    @Override
    public SandboxExecutionResult execCommand(String containerId, String[] cmd, long timeoutMs, int maxOutputBytes) {
        long startNs = System.nanoTime();
        ExecCreateCmdResponse exec = client().execCreateCmd(containerId)
                .withAttachStdout(true)
                .withAttachStderr(true)
                .withCmd(cmd)
                .exec();

        ByteArrayOutputStream stdout = new ByteArrayOutputStream();
        ByteArrayOutputStream stderr = new ByteArrayOutputStream();
        AtomicBoolean truncated = new AtomicBoolean(false);

        ResultCallback.Adapter<Frame> callback = new ResultCallback.Adapter<>() {
            @Override
            public void onNext(Frame frame) {
                byte[] payload = frame.getPayload();
                if (payload == null) {
                    return;
                }
                ByteArrayOutputStream target = frame.getStreamType() == StreamType.STDERR ? stderr : stdout;
                if (target.size() >= maxOutputBytes) {
                    truncated.set(true);
                    return;
                }
                int allowed = Math.min(payload.length, maxOutputBytes - target.size());
                target.write(payload, 0, allowed);
                if (allowed < payload.length) {
                    truncated.set(true);
                }
            }
        };

        boolean finished;
        try {
            finished = client().execStartCmd(exec.getId())
                    .exec(callback)
                    .awaitCompletion(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            finished = false;
        }

        long durationMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
        if (!finished) {
            return new SandboxExecutionResult(
                    false, -1,
                    stdout.toString(StandardCharsets.UTF_8),
                    stderr.toString(StandardCharsets.UTF_8),
                    true, truncated.get(), durationMs, containerId
            );
        }

        InspectExecResponse inspect = client().inspectExecCmd(exec.getId()).exec();
        int exitCode = inspect.getExitCodeLong() != null ? inspect.getExitCodeLong().intValue() : -1;
        return new SandboxExecutionResult(
                exitCode == 0, exitCode,
                stdout.toString(StandardCharsets.UTF_8),
                stderr.toString(StandardCharsets.UTF_8),
                false, truncated.get(), durationMs, containerId
        );
    }

    @Override
    public void forceRemoveContainer(String containerId) {
        try {
            client().removeContainerCmd(containerId).withForce(true).exec();
        } catch (Exception ignored) {
            // Best-effort cleanup
        }
    }
}
