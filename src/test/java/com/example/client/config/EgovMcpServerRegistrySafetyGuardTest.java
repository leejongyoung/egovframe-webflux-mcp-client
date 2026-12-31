package com.example.client.config;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.ai.tool.ToolCallback;
import org.springframework.ai.tool.definition.ToolDefinition;

import io.modelcontextprotocol.spec.McpSchema;

class EgovMcpServerRegistrySafetyGuardTest {

    @Test
    @DisplayName("이름에 delete가 포함된 도구는 원본 이름으로 차단 여부를 판단합니다")
    void renamedDestructiveToolIsGuarded() {
        assertThat(EgovMcpServerRegistry.requiresGuard(tool("delete-document", null))).isTrue();
    }

    @Test
    @DisplayName("readOnlyHint 가 true 인 도구는 차단 검사 없이 통과한다")
    void readOnlyToolIsNotGuarded() {
        McpSchema.Tool search = tool("searchDocuments",
                new McpSchema.ToolAnnotations(null, true, false, null, false, null));

        assertThat(EgovMcpServerRegistry.requiresGuard(search)).isFalse();
    }

    @Test
    @DisplayName("destructiveHint 가 true 인 도구는 이름과 관계없이 차단 검사가 걸린다")
    void destructiveHintIsGuarded() {
        McpSchema.Tool tool = tool("tidy-up",
                new McpSchema.ToolAnnotations(null, false, true, null, false, null));

        assertThat(EgovMcpServerRegistry.requiresGuard(tool)).isTrue();
    }

    @Test
    @DisplayName("비파괴적이어도 쓰기 가능한 도구는 호출 시점의 허용 상태를 확인한다")
    void checksCurrentPermissionBeforeCallingNonReadOnlyTool() {
        var runtime = new EgovMcpServerRegistry.ServerRuntime();
        var source = tool("check-report",
                new McpSchema.ToolAnnotations(null, false, false, true, false, null));
        var delegate = new ToolCallback() {
            int calls;
            public ToolDefinition getToolDefinition() {
                return ToolDefinition.builder().name("check_report").description("보고서").inputSchema("{}").build();
            }
            public String call(String input) {
                calls++;
                return "result";
            }
        };
        ToolCallback callback = EgovMcpServerRegistry.wrapWithSafetyGuard(delegate, source, runtime);

        assertThat(callback.call("{}")).contains("차단");
        assertThat(delegate.calls).isZero();
        runtime.restrictedAllowed = true;
        assertThat(callback.call("{}")).isEqualTo("result");
        runtime.restrictedAllowed = false;
        assertThat(callback.call("{}")).contains("차단");
        assertThat(delegate.calls).isOne();
    }

    @Test
    @DisplayName("읽기 힌트가 없으면 기존 위험 힌트와 이름 판별을 유지한다")
    void fallsBackOnlyWhenReadOnlyHintIsMissing() {
        assertThat(EgovMcpServerRegistry.requiresGuard(tool("search", null))).isFalse();
        assertThat(EgovMcpServerRegistry.requiresGuard(tool("publish",
                new McpSchema.ToolAnnotations(null, null, false, null, true, null)))).isTrue();
        assertThat(EgovMcpServerRegistry.requiresGuard(tool("generate",
                new McpSchema.ToolAnnotations(null, false, null, null, null, null)))).isTrue();
    }

    private static McpSchema.Tool tool(String name, McpSchema.ToolAnnotations annotations) {
        return McpSchema.Tool.builder()
                .name(name)
                .inputSchema(new McpSchema.JsonSchema("object", null, null, null, null, null))
                .annotations(annotations)
                .build();
    }
}
