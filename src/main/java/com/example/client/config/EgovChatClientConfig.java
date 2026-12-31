package com.example.client.config;

import org.springframework.ai.chat.client.ChatClient;
import org.springframework.ai.chat.model.MessageAggregator;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;

import com.example.client.repository.ChatMessageRepository;

import lombok.extern.slf4j.Slf4j;

/**
 * 채팅에 필요한 빈을 만든다. 이 클래스를 지우면 서버가 뜨지 않는다.
 *
 * ChatClient는 자동 구성이 기본 어드바이저 없이 만들지만, 보관할 메시지 수와
 * JDBC 저장 위치를 코드에 명시적으로 정하기 위해 직접 구성한다.
 *
 * 대화 메시지는 spring_ai_chat_memory 테이블에만 있고, 세션 테이블에는
 * 제목과 시각만 남는다. ChatMessageRepository가 두 Spring AI 버전에서 같은
 * 형식으로 읽고 쓴다(구현 근거는 클래스 설명 참고).
 */
@Slf4j
@Configuration
public class EgovChatClientConfig {

    /** 기본 어드바이저 없이 만든다. 어드바이저는 요청마다 다르기 때문이다. */
    @Bean
    public ChatClient chatClient(ChatModel chatModel) {
        log.info("ChatClient 구성: 기본 어드바이저 없이 생성");
        return ChatClient.builder(chatModel).build();
    }

    /** 스트리밍 청크를 한 응답으로 합친다. 저장과 화면 전달은 응답이 끝난 뒤 한다. */
    @Bean
    public MessageAggregator messageAggregator() {
        return new MessageAggregator();
    }

    @Bean
    public ChatMessageRepository chatMessageRepository(JdbcTemplate jdbc,
            @Value("${app.chat.memory.max-messages:50}") int maxMessages) {
        return new ChatMessageRepository(jdbc, maxMessages);
    }
}
