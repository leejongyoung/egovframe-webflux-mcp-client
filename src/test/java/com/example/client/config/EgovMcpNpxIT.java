package com.example.client.config;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.ai.mcp.client.common.autoconfigure.properties.McpStdioClientProperties;

import io.modelcontextprotocol.spec.McpSchema;
import com.fasterxml.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;

/** 포크 CI에서 미리 빌드한 egovframe-mcp-check를 사용합니다. */
class EgovMcpNpxIT {

    private static final String TOOL = "egov_check_compliance";

    @Test
    void reconnectAndStopReleaseNpxProcesses(@TempDir Path temp) throws Exception {
        var props = new McpStdioClientProperties();
        boolean windows = File.separatorChar == '\\';
        String command = "node --require ./trace.cjs check-fixture/build/index.js";
        var args = windows ? List.of("/d", "/c", "npx", "--offline", "--call", command)
                : List.of("--offline", "--call", command);
        props.getConnections().put("check", new McpStdioClientProperties.Parameters(
                windows ? "cmd" : "npx", args, Map.of()));
        var registry = new EgovMcpServerRegistry(null, props, null, new ObjectMapper(), null, 15_000, "test", "");
        Path project = Files.createDirectory(temp.resolve("한글 프로젝트"));
        Path sources = Files.createDirectories(project.resolve("src/main/java/demo/web"));
        List<ProcessHandle> second;
        try {
            Path before = writeController(sources, "BeforeController");
            var first = connectAndCheck(registry, project, before);
            registry.disconnect("check");
            assertThat(registry.getServerStatus("check").status()).isEqualTo("DISCONNECTED");
            if (windows) assertThat(first).noneMatch(ProcessHandle::isAlive);
            Files.delete(before);
            second = connectAndCheck(registry, project, writeController(sources, "AfterController"));
            assertExited(first);
        } finally {
            registry.shutdown();
        }
        assertExited(second);
    }

    private static Path writeController(Path sources, String name) throws Exception {
        return Files.writeString(sources.resolve(name + ".java"), """
                package demo.web;
                public class %s {
                    public String list() { return "ok"; }
                }
                """.formatted(name));
    }

    private static List<ProcessHandle> connectAndCheck(EgovMcpServerRegistry registry, Path project, Path file) {
        var jvm = ProcessHandle.current();
        var existing = jvm.descendants().toList();
        var status = registry.connect("check");
        assertThat(status.status()).as("연결 실패 사유: %s", status.lastError()).isEqualTo("CONNECTED");
        assertThat(status.tools()).containsExactly(TOOL);
        var processes = jvm.descendants().filter(p -> !existing.contains(p)).toList();
        assertThat(processes).as("npx 실행기와 MCP 서버").hasSizeGreaterThanOrEqualTo(2);
        processes.forEach(p -> System.out.printf("stdio pid=%d image=%s%n", p.pid(), p.info().command().orElse("?")));
        var request = new McpSchema.CallToolRequest(TOOL, Map.of("projectPath", project.toString()));
        var result = registry.getClient("check").callTool(request).block(Duration.ofSeconds(15));
        assertThat(result).isNotNull();
        assertThat(result.isError()).as("%s", result.content()).isNotEqualTo(true);
        var report = (McpSchema.TextContent) result.content().get(0);
        assertThat(report.text()).contains("src/main/java/demo/web/" + file.getFileName(), "missing @Controller");
        return processes;
    }

    private static void assertExited(List<ProcessHandle> processes) throws Exception {
        var exits = processes.stream().map(ProcessHandle::onExit).toArray(CompletableFuture<?>[]::new);
        try {
            CompletableFuture.allOf(exits).get(5, TimeUnit.SECONDS);
        } finally {
            processes.forEach(p -> System.out.printf("stdio pid=%d alive=%s%n", p.pid(), p.isAlive()));
        }
        assertThat(processes).noneMatch(ProcessHandle::isAlive);
    }
}
