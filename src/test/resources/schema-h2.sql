CREATE TABLE spring_ai_chat_sessions (
    session_id VARCHAR(64) PRIMARY KEY,
    title VARCHAR(255) NOT NULL,
    created_at TIMESTAMP NOT NULL,
    last_message_at TIMESTAMP NOT NULL
);

CREATE TABLE spring_ai_chat_memory (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    conversation_id VARCHAR(64) NOT NULL,
    type VARCHAR(16) NOT NULL,
    content TEXT NOT NULL,
    "timestamp" TIMESTAMP NOT NULL,
    sequence_id BIGINT NOT NULL,
    CONSTRAINT fk_memory_session FOREIGN KEY (conversation_id) REFERENCES spring_ai_chat_sessions (session_id)
);

CREATE INDEX idx_memory_conversation_sequence ON spring_ai_chat_memory (conversation_id, sequence_id);
