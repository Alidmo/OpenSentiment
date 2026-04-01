package com.reviewsentinel.service;

import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import com.reviewsentinel.domain.AnalysisResult;
import com.reviewsentinel.domain.RawReview;
import com.reviewsentinel.domain.Sentiment;
import com.reviewsentinel.exception.LLMProcessingException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.util.concurrent.ExecutionException;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Task 3 Integration Tests — ReviewAnalysisService
 *
 * Uses WireMock to stub the Ollama HTTP API (/api/chat).
 * No real LLM or Kafka/ES needed; those auto-configs are excluded.
 *
 * Test cases:
 *  1. Happy path  – WireMock returns valid LLM JSON → assert AnalysisResult
 *  2. Timeout     – WireMock delays 3 s > 2 s TimeLimiter → assert DLQ exception
 *  3. Malformed   – WireMock returns garbage JSON → assert parse exception
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
                "spring.autoconfigure.exclude=" +
                "org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration," +
                "org.springframework.boot.autoconfigure.data.elasticsearch.ElasticsearchDataAutoConfiguration," +
                "org.springframework.boot.autoconfigure.elasticsearch.ElasticsearchClientAutoConfiguration," +
                "org.springframework.boot.autoconfigure.elasticsearch.ElasticsearchRestClientAutoConfiguration"
        }
)
@ActiveProfiles("test")
class ReviewAnalysisServiceIT {

    // Static WireMock extension — started before Spring context so
    // @DynamicPropertySource can read the dynamic port.
    @RegisterExtension
    static WireMockExtension wireMock = WireMockExtension.newInstance()
            .options(wireMockConfig().dynamicPort())
            .build();

    @DynamicPropertySource
    static void configureOllamaBaseUrl(DynamicPropertyRegistry registry) {
        registry.add("spring.ai.ollama.base-url", wireMock::baseUrl);
    }

    @Autowired
    ReviewAnalysisService service;

    // ── Helpers ───────────────────────────────────────────────────────────────

    private static final String OLLAMA_CHAT_PATH = "/api/chat";

    private static final String SUCCESS_RESPONSE = """
            {
              "model": "phi3",
              "created_at": "2024-01-01T00:00:00Z",
              "message": {
                "role": "assistant",
                "content": "{\\"sentiment\\":\\"POSITIVE\\",\\"bot_probability\\":0.05,\\"summary\\":\\"Customer loved the fast shipping.\\"}"
              },
              "done": true,
              "done_reason": "stop"
            }
            """;

    private static final String MALFORMED_RESPONSE = """
            {
              "model": "phi3",
              "created_at": "2024-01-01T00:00:00Z",
              "message": {
                "role": "assistant",
                "content": "I cannot determine the sentiment of this review."
              },
              "done": true
            }
            """;

    private RawReview sampleReview(String id) {
        return new RawReview(id, "user-42", "prod-99",
                "The delivery was super fast and the product is amazing!");
    }

    // ── Tests ─────────────────────────────────────────────────────────────────

    @Test
    void whenOllamaReturnsValidJson_shouldParseAnalysisResult() throws Exception {
        wireMock.stubFor(post(urlEqualTo(OLLAMA_CHAT_PATH))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody(SUCCESS_RESPONSE)));

        AnalysisResult result = service.analyze(sampleReview("rev-success")).get();

        assertThat(result.sentiment()).isEqualTo(Sentiment.POSITIVE);
        assertThat(result.botProbability()).isEqualTo(0.05);
        assertThat(result.summary()).contains("fast shipping");

        wireMock.verify(1, postRequestedFor(urlEqualTo(OLLAMA_CHAT_PATH)));
    }

    @Test
    void whenOllamaExceedsTimeLimiter_shouldThrowLLMProcessingException() {
        // Delay is 3 000 ms; test profile TimeLimiter is 2 000 ms → timeout fires first
        wireMock.stubFor(post(urlEqualTo(OLLAMA_CHAT_PATH))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withFixedDelay(3_000)
                        .withBody(SUCCESS_RESPONSE)));

        // The CompletableFuture completes exceptionally; .get() wraps it in ExecutionException
        assertThatThrownBy(() -> service.analyze(sampleReview("rev-timeout")).get())
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(LLMProcessingException.class)
                .hasMessageContaining("rev-timeout");
    }

    @Test
    void whenOllamaReturnsNonJsonContent_shouldThrowLLMProcessingException() {
        wireMock.stubFor(post(urlEqualTo(OLLAMA_CHAT_PATH))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody(MALFORMED_RESPONSE)));

        assertThatThrownBy(() -> service.analyze(sampleReview("rev-malformed")).get())
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(LLMProcessingException.class);
    }

    @Test
    void whenOllamaReturns500_shouldTriggerFallback() {
        wireMock.stubFor(post(urlEqualTo(OLLAMA_CHAT_PATH))
                .willReturn(aResponse().withStatus(500)));

        assertThatThrownBy(() -> service.analyze(sampleReview("rev-500")).get())
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(LLMProcessingException.class);
    }
}
