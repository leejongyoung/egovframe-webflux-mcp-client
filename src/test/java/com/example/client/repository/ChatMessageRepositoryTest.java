package com.example.client.repository;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.ai.chat.messages.AssistantMessage;
import org.springframework.ai.chat.messages.UserMessage;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.embedded.EmbeddedDatabaseBuilder;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.springframework.jdbc.datasource.embedded.EmbeddedDatabaseType;
import org.springframework.jdbc.datasource.embedded.EmbeddedDatabase;

class ChatMessageRepositoryTest {

    private EmbeddedDatabase database;
    private ChatMessageRepository repository;

    @BeforeEach
    void createSchema() {
        database = new EmbeddedDatabaseBuilder().setType(EmbeddedDatabaseType.H2)
                .addScript("classpath:schema-h2.sql").build();
        repository = new ChatMessageRepository(new JdbcTemplate(database), 3);
        new JdbcTemplate(database).update("INSERT INTO spring_ai_chat_sessions VALUES ('a', '시험', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)");
    }

    @AfterEach
    void removeSchema() {
        database.shutdown();
    }

    @Test
    void keepsStoredOrderAndSkipsToolMessages() {
        repository.beginTurn("a", "첫 질문");
        repository.saveAnswer("a", new AssistantMessage("첫 답변"));
        repository.beginTurn("a", "둘째 질문");
        repository.saveAnswer("a", new AssistantMessage("둘째 답변"));
        repository.beginTurn("a", "셋째 질문");

        var messages = repository.findMessages("a");
        assertThat(messages).hasSize(3);
        assertThat(((UserMessage) messages.get(2)).getText()).isEqualTo("셋째 질문");
        assertThat(messages.stream().noneMatch(msg -> msg instanceof AssistantMessage answer && answer.getText().isBlank())).isTrue();
    }

    @Test
    void trimsOldestAnswerAfterWindow() {
        repository.beginTurn("a", "첫 질문");
        repository.saveAnswer("a", new AssistantMessage("첫 답변"));
        repository.beginTurn("a", "둘째 질문");
        repository.saveAnswer("a", new AssistantMessage("둘째 답변"));
        repository.beginTurn("a", "셋째 질문");
        repository.saveAnswer("a", new AssistantMessage("셋째 답변"));
        repository.beginTurn("a", "넷째 질문");

        var stored = repository.findMessages("a");
        assertThat(stored).hasSize(3);
        assertThat(((UserMessage) stored.get(2)).getText()).isEqualTo("넷째 질문");
    }

    @Test
    void rejectsUnknownSessions() {
        assertThat(repository.findMessages("none")).isEmpty();
        assertThatThrownBy(() -> repository.beginTurn("none", "질문")).isInstanceOf(IllegalArgumentException.class);
    }
}
