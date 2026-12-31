package com.example.client.repository;

import java.util.List;

import org.springframework.ai.chat.messages.AssistantMessage;
import org.springframework.ai.chat.messages.Message;
import org.springframework.ai.chat.messages.SystemMessage;
import org.springframework.ai.chat.messages.UserMessage;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.util.Assert;
import org.springframework.util.StringUtils;

/** Spring AI 2.0과 2.1에서 같은 PostgreSQL 대화 이력을 사용합니다. */
@Repository
public class ChatMessageRepository {

    private final JdbcTemplate jdbc;
    private final int maxMessages;

    public ChatMessageRepository(JdbcTemplate jdbc, @Value("${app.chat.memory.max-messages:50}") int maxMessages) {
        Assert.isTrue(maxMessages > 0, "app.chat.memory.max-messages는 양수여야 합니다.");
        this.jdbc = jdbc;
        this.maxMessages = maxMessages;
    }

    public List<Message> findMessages(String sessionId) {
        return jdbc.query("""
                SELECT type, content FROM spring_ai_chat_memory
                WHERE conversation_id = ? AND type <> 'TOOL' ORDER BY sequence_id
                """, (rs, row) -> switch (rs.getString("type")) {
                    case "USER" -> new UserMessage(rs.getString("content"));
                    case "ASSISTANT" -> new AssistantMessage(rs.getString("content"));
                    case "SYSTEM" -> new SystemMessage(rs.getString("content"));
                    default -> throw new IllegalStateException("지원하지 않는 메시지 유형입니다.");
                }, sessionId);
    }

    @Transactional
    public void beginTurn(String sessionId, String question) {
        if (!lockSession(sessionId)) throw new IllegalArgumentException("존재하지 않는 세션입니다: " + sessionId);
        append(sessionId, "USER", question);
    }

    @Transactional
    public void saveAnswer(String sessionId, AssistantMessage answer) {
        // 도구 호출은 모델 내부 단계이며 기존 JDBC 형식에도 저장하지 않습니다.
        if (answer.hasToolCalls() || (!StringUtils.hasText(answer.getText()) && answer.getMedia().isEmpty())) return;
        if (lockSession(sessionId)) append(sessionId, "ASSISTANT", answer.getText());
    }

    public void clear(String sessionId) {
        if (lockSession(sessionId)) jdbc.update("DELETE FROM spring_ai_chat_memory WHERE conversation_id = ?", sessionId);
    }

    // 같은 대화의 순번 배정과 삭제만 직렬화합니다. 모델 응답을 기다리는 동안에는 잠그지 않습니다.
    private boolean lockSession(String sessionId) {
        return !jdbc.queryForList("SELECT session_id FROM spring_ai_chat_sessions WHERE session_id = ? FOR UPDATE",
                String.class, sessionId).isEmpty();
    }

    private void append(String sessionId, String type, String content) {
        var window = jdbc.queryForObject("""
                SELECT COALESCE(MAX(sequence_id), -1) + 1, COUNT(*), COUNT(CASE WHEN type = 'SYSTEM' THEN 1 END)
                FROM spring_ai_chat_memory WHERE conversation_id = ?
                """, (rs, row) -> new Window(rs.getLong(1), rs.getInt(2), rs.getInt(3)), sessionId);
        jdbc.update("""
                INSERT INTO spring_ai_chat_memory (conversation_id, type, content, "timestamp", sequence_id)
                VALUES (?, ?, ?, CURRENT_TIMESTAMP, ?)
                """, sessionId, type, content, window.next());
        if (window.size() < maxMessages) return;

        // 시스템 메시지는 보존하고, 남길 이력이 답변으로 시작하면 그 답변도 함께 지웁니다.
        jdbc.update("""
                DELETE FROM spring_ai_chat_memory WHERE conversation_id = ? AND type <> 'SYSTEM'
                AND sequence_id < COALESCE((
                    SELECT MIN(sequence_id) FROM (
                        SELECT sequence_id, type FROM spring_ai_chat_memory
                        WHERE conversation_id = ? AND type <> 'SYSTEM' ORDER BY sequence_id DESC LIMIT ?
                    ) recent WHERE type = 'USER'
                ), ?)
                """, sessionId, sessionId, Math.max(0, maxMessages - window.systems()), window.next() + 1);
    }

    private record Window(long next, int size, int systems) {}
}
