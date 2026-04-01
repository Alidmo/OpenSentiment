package com.reviewsentinel;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.kafka.core.KafkaTemplate;
import com.reviewsentinel.domain.RawReview;
import org.springframework.ai.chat.model.ChatModel;

/**
 * Smoke test: Spring context loads cleanly.
 *
 * Kafka, Elasticsearch and Ollama auto-configs are excluded so this
 * test needs no running infrastructure — it just validates that all
 * beans wire up without errors.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
                "spring.autoconfigure.exclude=" +
                "org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration," +
                "org.springframework.boot.autoconfigure.data.elasticsearch.ElasticsearchDataAutoConfiguration," +
                "org.springframework.boot.autoconfigure.elasticsearch.ElasticsearchClientAutoConfiguration," +
                "org.springframework.boot.autoconfigure.elasticsearch.ElasticsearchRestClientAutoConfiguration," +
                "org.springframework.ai.autoconfigure.ollama.OllamaChatAutoConfiguration," +
                "org.springframework.ai.autoconfigure.ollama.OllamaAutoConfiguration"
        }
)
@ActiveProfiles("test")
class ReviewSentinelApplicationTest {

    @MockitoBean
    private KafkaTemplate<String, RawReview> kafkaTemplate;

    @MockitoBean
    private com.reviewsentinel.repository.EnrichedReviewRepository enrichedReviewRepository;

    @MockitoBean
    private ChatModel chatModel;

    @Test
    void contextLoads() {
        // Passes if no bean wiring exceptions are thrown on startup
    }
}
