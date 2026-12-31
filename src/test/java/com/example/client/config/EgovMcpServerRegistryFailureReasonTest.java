package com.example.client.config;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.ai.mcp.client.common.autoconfigure.properties.McpStreamableHttpClientProperties;
import org.springframework.ai.mcp.server.webflux.transport.WebFluxStreamableServerTransportProvider;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.server.reactive.ReactorHttpHandlerAdapter;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.server.RouterFunctions;

import com.example.client.dto.ServerStatusDto;
import tools.jackson.databind.json.JsonMapper;

import io.modelcontextprotocol.server.McpServer;
import io.modelcontextprotocol.spec.McpSchema;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 연결 실패 사유가 화면에 쓸 만한 형태로 기록되는지 검증한다.
 *
 * 두 축이 있다. 첫째, '인증' 과 그 밖을 구분하는가 - 고칠 곳이 다르기 때문이다.
 * 둘째, 사유 문구가 구체적인가 - SDK 가 덮어쓴 일반 메시지나 블로킹 타임아웃이 아니라
 * 실제 원인이 남아야 한다.
 *
 * 구분이 필요한 이유는 고칠 곳이 다르기 때문이다 - 인증이면 환경변수 MCP_API_KEY 를,
 * 그 밖이면 서버를 띄우고 [연결] 을 눌러야 한다. 화면 문구가 하나면 사용자를 반대편으로 보낸다.
 *
 * SDK 의 initialize() 가 원인을 일반 RuntimeException 으로 덮기 때문에 예외 메시지만으로는
 * 두 경우가 같은 문장이 된다. 그래서 cause 체인에서 서버가 보낸 JSON-RPC 오류 코드를 찾아
 * 판정한다. 그 경로 전체를 실제 SDK 로 통과시켜 확인한다.
 */
class EgovMcpServerRegistryFailureReasonTest {

    private static final String SERVER_NAME = "rag-server";
    private static final int ERROR_CODE_UNAUTHORIZED = -32001;

    private static final String SERVER_REASON =
            "요청에 X-MCP-API-Key 헤더가 없습니다. 클라이언트의 MCP 서버 연결 설정에 이 헤더를 추가하세요. "
            + "서버 설정은 정상입니다. 키 값은 대화에 노출하지 마세요.";

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = "request-1")
    @DisplayName("서버가 403 + JSON-RPC 오류를 주면 인증 실패로 판정하고 서버 문구를 그대로 쓴다")
    void jsonRpcErrorIsClassifiedAsAuthFailure(String requestId) {
        JsonMapper mapper = new JsonMapper();
        var response = mapper.createObjectNode().put("jsonrpc", McpSchema.JSONRPC_VERSION).put("id", requestId);
        response.putObject("error").put("code", ERROR_CODE_UNAUTHORIZED).put("message", SERVER_REASON);
        byte[] body = mapper.writeValueAsBytes(response);

        DisposableServer server = stubServer(403, body, "application/json");
        try {
            ServerStatusDto dto = registryFor(server.port()).connect(SERVER_NAME);

            assertThat(dto.status()).isEqualTo("FAILED");
            assertThat(dto.authFailed()).isTrue();
            assertThat(dto.lastError()).isEqualTo(SERVER_REASON);
        } finally {
            server.disposeNow();
        }
    }

    @Test
    @DisplayName("서버가 평문으로 거부하면 인증 실패로 판정할 수 없다 - 본문이 JSON-RPC 여야 하는 이유")
    void plainTextRejectionCannotBeClassified() {
        DisposableServer server = stubServer(
                403, SERVER_REASON.getBytes(StandardCharsets.UTF_8), "text/plain;charset=UTF-8");
        try {
            ServerStatusDto dto = registryFor(server.port()).connect(SERVER_NAME);

            assertThat(dto.status()).isEqualTo("FAILED");
            assertThat(dto.authFailed()).isFalse();
            assertThat(dto.lastError()).contains("403");
        } finally {
            server.disposeNow();
        }
    }

    @Test
    @DisplayName("서버가 꺼져 있으면 인증 실패가 아니라 연결 실패로 남는다")
    void connectionRefusedIsNotAuthFailure() {
        ServerStatusDto dto = registryFor(1).connect(SERVER_NAME);   // 포트 1 - 아무도 듣지 않는다

        assertThat(dto.status()).isEqualTo("FAILED");
        assertThat(dto.authFailed()).isFalse();
        // 일반 RuntimeException 메시지가 아니라 체인 최하위의 구체적 사유가 남아야 한다
        assertThat(dto.lastError())
                .contains("Connection refused")
                .doesNotContain("Client failed to initialize");
    }

    @Test
    @DisplayName("stdio stderr 가 있으면 그것을 앞세우고 예외 메시지는 괄호에 남긴다")
    void stdErrIsPreferredOverExceptionMessage() {
        EgovMcpServerRegistry registry = registryFor(1);
        var runtime = new EgovMcpServerRegistry.ServerRuntime();
        runtime.lastStdErr = "Error: None of the specified directories are accessible";

        registry.recordFailure(runtime,
                new IllegalStateException("Timeout on blocking read for 15000000000 NANOSECONDS"), null);

        assertThat(runtime.authFailed).isFalse();
        assertThat(runtime.lastError)
                .startsWith("Error: None of the specified directories are accessible")
                .contains("Timeout on blocking read");
    }

    @Test
    @DisplayName("연결 후 핑 실패에는 이전 정상 진단 출력을 붙이지 않는다")
    void pingFailureDoesNotReportStartupLog() {
        var runtime = new EgovMcpServerRegistry.ServerRuntime();
        runtime.status = EgovMcpServerRegistry.Status.CONNECTED;
        runtime.lastStdErr = "임베딩 모델 로드 완료";
        registryFor(1).recordFailure(runtime, new IllegalStateException("Timeout"), "서버 응답 없음: ");

        assertThat(runtime.status).isEqualTo(EgovMcpServerRegistry.Status.FAILED);
        assertThat(runtime.lastError).isEqualTo("서버 응답 없음: Timeout");
    }

    @Test
    @DisplayName("stderr 는 한 번 쓰면 비워져 다음 실패에 재사용되지 않는다")
    void stdErrIsConsumedOnce() {
        EgovMcpServerRegistry registry = registryFor(1);
        var runtime = new EgovMcpServerRegistry.ServerRuntime();
        runtime.lastStdErr = "Error: 첫 번째 사유";

        registry.recordFailure(runtime, new IllegalStateException("처음"), null);
        registry.recordFailure(runtime, new IllegalStateException("나중"), null);

        assertThat(runtime.lastError).isEqualTo("나중");
    }

    @Test
    @DisplayName("stderr 가 없으면 체인 최하위 메시지만 쓰고 prefix 를 붙인다")
    void withoutStdErrUsesDeepestMessage() {
        EgovMcpServerRegistry registry = registryFor(1);
        var runtime = new EgovMcpServerRegistry.ServerRuntime();

        registry.recordFailure(runtime,
                new RuntimeException("겉면", new IllegalStateException("속 사유")), "서버 응답 없음: ");

        assertThat(runtime.lastError).isEqualTo("서버 응답 없음: 속 사유");
    }

    @Test
    @DisplayName("종료 뒤에 실행된 초기 연결 작업은 끊긴 서버에 다시 접속하지 않습니다")
    void delayedStartupDoesNotReconnectAfterStop() {
        EgovMcpServerRegistry registry = registryFor(1);
        registry.start();
        registry.stop();

        registry.tryConnectAll();

        ServerStatusDto status = registry.getServerStatus(SERVER_NAME);
        assertThat(status.status()).isEqualTo("DISCONNECTED");
        assertThat(status.lastError()).isNull();
    }

    @Test
    @DisplayName("서버 응답이 끊기면 이전 도구를 지우고 재연결 후에도 위험 작업을 차단합니다")
    void failedPingClearsToolsAndPermissionBeforeRetry() {
        var transport = WebFluxStreamableServerTransportProvider.builder().messageEndpoint("/mcp").build();
        var tool = McpSchema.Tool.builder().name("ingestDocument").description("문서 적재")
                .inputSchema(new McpSchema.JsonSchema("object", Map.of(), null, null, null, null)).build();
        var handler = new ReactorHttpHandlerAdapter(RouterFunctions.toHttpHandler(transport.getRouterFunction()));
        var unavailable = new AtomicBoolean();
        var mcp = McpServer.sync(transport)
                .toolCall(tool, (exchange, request) -> McpSchema.CallToolResult.builder().addTextContent("ok").build())
                .build();
        try {
            var http = HttpServer.create().host("127.0.0.1").port(0)
                    .handle((req, res) -> unavailable.get() ? res.status(503).send() : handler.apply(req, res))
                    .bindNow();
            var registry = registryFor(http.port());
            try {
                assertThat(registry.connect(SERVER_NAME).tools()).containsExactly("ingestDocument");
                assertThat(registry.setRestrictedAllowed(SERVER_NAME, true).restrictedAllowed()).isTrue();

                unavailable.set(true);
                assertThat(registry.getToolCallbacks(SERVER_NAME)).isEmpty();
                var failed = registry.getServerStatus(SERVER_NAME);
                assertThat(failed.status()).isEqualTo("FAILED");
                assertThat(failed.lastError()).isNotBlank();
                assertThat(failed.tools()).isEmpty();
                assertThat(failed.restrictedAllowed()).isFalse();

                unavailable.set(false);
                var retried = registry.connect(SERVER_NAME);
                assertThat(retried.tools()).containsExactly("ingestDocument");
                assertThat(retried.restrictedAllowed()).isFalse();
            } finally {
                registry.disconnect(SERVER_NAME);
                http.disposeNow();
            }
        } finally {
            mcp.close();
        }
    }

    @Test
    @DisplayName("두 번째 페이지까지 한 번씩 조회하고 표시 이름이 겹쳐도 각 원본 도구를 호출합니다")
    void usesOneCompleteListingForNamesAndPermissions() {
        var mapper = new JsonMapper();
        var pages = new AtomicInteger();
        var failSecondPage = new AtomicBoolean();
        var http = HttpServer.create().host("127.0.0.1").port(0).handle((request, response) -> {
            if (!request.method().name().equals("POST")) return response.status(405).send();
            return request.receive().aggregate().asString().flatMap(body -> {
                var rpc = mapper.readTree(body);
                if (!rpc.has("id")) return response.status(202).send().then();
                var params = rpc.path("params");
                var result = mapper.createObjectNode();
                switch (rpc.path("method").asString()) {
                    case "initialize" -> {
                        result.put("protocolVersion", params.path("protocolVersion").asString());
                        result.putObject("capabilities").putObject("tools");
                        result.putObject("serverInfo").put("name", "pages").put("version", "1");
                    }
                    case "tools/list" -> {
                        pages.incrementAndGet();
                        boolean second = "next".equals(params.path("cursor").asString(""));
                        if (second && failSecondPage.get()) return response.status(503).send().then();
                        if (!second) result.put("nextCursor", "next");
                        var tool = result.putArray("tools").addObject();
                        tool.put("name", second ? "check_report" : "check-report");
                        tool.put("description", second ? "저장" : "조회");
                        tool.putObject("inputSchema").put("type", "object");
                        tool.putObject("annotations").put("readOnlyHint", !second);
                    }
                    case "tools/call" -> result.putArray("content").addObject()
                            .put("type", "text").put("text", params.path("name").asString());
                    default -> throw new IllegalArgumentException(body);
                }
                var reply = mapper.createObjectNode().put("jsonrpc", "2.0");
                reply.set("id", rpc.get("id"));
                reply.set("result", result);
                return response.header("Content-Type", "application/json")
                        .sendString(Mono.just(reply.toString())).then();
            });
        }).bindNow();
        var registry = registryFor(http.port());
        try {
            var status = registry.connect(SERVER_NAME);
            assertThat(status.tools()).containsExactly("check-report", "check_report");
            pages.set(0);
            var tools = registry.getToolCallbacks(SERVER_NAME);
            assertThat(pages.get()).isEqualTo(2);
            assertThat(tools).hasSize(2);
            var read = tools.get(0).callback();
            var write = tools.get(1).callback();
            assertThat(read.getToolDefinition().name()).isEqualTo("check_report");
            assertThat(write.getToolDefinition().name()).isNotEqualTo(read.getToolDefinition().name());
            assertThat(read.call("{}")).contains("check-report");
            assertThat(write.call("{}")).contains("차단");
            registry.setRestrictedAllowed(SERVER_NAME, true);
            assertThat(write.call("{}")).contains("check_report");

            failSecondPage.set(true);
            assertThat(registry.getToolCallbacks(SERVER_NAME)).isEmpty();
            var failed = registry.getServerStatus(SERVER_NAME);
            assertThat(failed.status()).isEqualTo("FAILED");
            assertThat(failed.tools()).isEmpty();
            assertThat(failed.restrictedAllowed()).isFalse();
        } finally {
            registry.disconnect(SERVER_NAME);
            http.disposeNow();
        }
    }

    // helpers

    private DisposableServer stubServer(int status, byte[] body, String contentType) {
        return HttpServer.create().host("127.0.0.1").port(0)
                .handle((request, response) -> response.status(status)
                        .header("Content-Type", contentType)
                        .sendByteArray(Mono.just(body)))
                .bindNow();
    }

    private EgovMcpServerRegistry registryFor(int port) {
        McpStreamableHttpClientProperties props = new McpStreamableHttpClientProperties();
        props.getConnections().put(SERVER_NAME,
                new McpStreamableHttpClientProperties.ConnectionParameters(
                        "http://127.0.0.1:" + port, "/mcp"));

        return new EgovMcpServerRegistry(
                props, null, webClientBuilderProvider(), new JsonMapper(),
                null, 10_000L, "test-client", "any-key");
    }

    private ObjectProvider<WebClient.Builder> webClientBuilderProvider() {
        return new ObjectProvider<>() {
            @Override
            public WebClient.Builder getObject() {
                return WebClient.builder();
            }

            @Override
            public WebClient.Builder getObject(Object... args) {
                return WebClient.builder();
            }
        };
    }
}
