package com.aegisops.runtime.sandbox;

import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveOutputStream;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * 内存 TAR 流构造器（Review D6）：
 * 将待分析日志切片与 Python 分析脚本直接打包成内存 tar 字节流，通过 Docker putArchive 注入容器内存 /tmp (tmpfs)，
 * 彻底零宿主机目录 Bind Mount，兼顾 Windows WSL2 / Linux 跨平台一致性与最高级别文件系统隔离。
 */
public final class TarArchiveBuilder {

    private TarArchiveBuilder() {
    }

    public static byte[] buildFromTextFiles(Map<String, String> files) {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (TarArchiveOutputStream tarOut = new TarArchiveOutputStream(bos)) {
            tarOut.setLongFileMode(TarArchiveOutputStream.LONGFILE_POSIX);
            for (Map.Entry<String, String> entry : files.entrySet()) {
                byte[] content = entry.getValue().getBytes(StandardCharsets.UTF_8);
                TarArchiveEntry tarEntry = new TarArchiveEntry(entry.getKey());
                tarEntry.setSize(content.length);
                tarEntry.setMode(0644);
                tarOut.putArchiveEntry(tarEntry);
                tarOut.write(content);
                tarOut.closeArchiveEntry();
            }
            tarOut.finish();
        } catch (IOException e) {
            throw new IllegalStateException("Failed to build in-memory TAR archive", e);
        }
        return bos.toByteArray();
    }
}
