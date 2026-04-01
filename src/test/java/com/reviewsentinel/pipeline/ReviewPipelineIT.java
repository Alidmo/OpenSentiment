package com.reviewsentinel.pipeline;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import com.reviewsentinel.domain.RawReview;
import com.reviewsentinel.domain.Sentiment;
import com.reviewsentinel.repository.EnrichedReviewRepository;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.elasticsearch.ElasticsearchContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Full end-to-end pipeline integration test.
 *
 * Containers:
 *   - KafkaContainer    (Confluent CP-Kafka — Kafka wire protocol compatible)
 *   - ElasticsearchContainer (ES 8.x, security off)
 *   - WireMockExtension (stubs Ollama HTTP API)
 *
 * Test scenarios:
 *   A. Happy path  — valid LLM response → EnrichedReview saved to ES
 *   B. DLQ path    — LLM times out (WireMock 3 s delay > 2 s TimeLimiter)
 *                    → original RawReview lands on raw-reviews-dlq
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@Testcontainers
class ReviewPipelineIT {

    // ── Infrastructure ────────────────────────────────────────────────────────

    @Container
    static KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @Container
    static ElasticsearchContainer elasticsearch =
            new ElasticsearchContainer(
                    DockerImageName.parse("docker.elastic.co/elasticsearch/elasticsearch:8.17.0"))
                    .withEnv("xpack.security.enabled", "false")
                    .withEnv("xpack.security.http.ssl.enabled", "false")
                    .withEnv("ES_JAVA_OPTS", "-Xms256m -Xmx256m");

    @RegisterExtension
    static WireMockExtension wireMock = WireMockExtension.newInstance()
            .options(wireMockConfig().dynamicPort())
            .build();

    @DynamicPropertySource
    static void configureContainers(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("spring.elasticsearch.uris",
                () -> "http://" + elasticsearch.getHttpHostAddress());
        registry.add("spring.ai.ollama.base-url", wireMock::baseUrl);
    }

    // ── Spring beans ──────────────────────────────────────────────────────────

    @Autowired
    KafkaTemplate<String, RawReview> kafkaTemplate;

    @Autowired
    EnrichedReviewRepository reviewRepository;

    @Autowired
    ObjectMapper objectMapper;

    @Value("${spring.kafka.topics.raw-reviews}")
    String rawReviewsTopic;

    @Value("${spring.kafka.topics.dlq}")
    String dlqTopic;

    private static final String OLLAMA_CHAT_PATH = "/api/chat";

    // ── Setup / Teardown ──────────────────────────────────────────────────────

    @BeforeEach
    void cleanEs() {
        reviewRepository.deleteAll();
    }

    @AfterEach
    void resetWireMock() {
        wireMock.resetAll();
    }

    // ── Tests ─────────────────────────────────────────────────────────────────

    /**
     * Scenario A: Happy path
     * WireMock returns a valid JSON response immediately.
     * Awaitility polls ES until the EnrichedReview appears.
     */
    @Test
    void whenLlmRespondsSuccessfully_shouldIndexEnrichedReview() {
        String productId = "prod-" + UUID.randomUUID();
        RawReview review = new RawReview(
                UUID.randomUUID().toString(), "user-1", productId,
                "Absolutely love this product. Fast delivery, excellent quality.");

        wireMock.stubFor(post(urlEqualTo(OLLAMA_CHAT_PATH))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody(buildOllamaResponse(
                                "POSITIVE", 0.04,
                                "Customer praised quality and fast delivery."))));

        kafkaTemplate.send(rawReviewsTopic, review.reviewId(), review);

        await().atMost(30, SECONDS)
                .pollInterval(Duration.ofMillis(500))
                .untilAsserted(() -> {
                    var results = reviewRepository.findByProductIdAndSentiment(
                            productId, Sentiment.POSITIVE);
                    assertThat(results).hasSize(1);
                    assertThat(results.get(0).getBotProbability()).isEqualTo(0.04);
                    assertThat(results.get(0).getSummary()).contains("quality");
                });
    }

    /**
     * Scenario B: DLQ fallback
     * WireMock delays 3 000 ms; TimeLimiter fires at 2 000 ms.
     * Awaitility polls the DLQ Kafka topic until the original review appears.
     */
    @Test
    void whenLlmTimesOut_shouldSendOriginalReviewToDlq() throws Exception {
        String reviewId = UUID.randomUUID().toString();
        RawReview review = new RawReview(
                reviewId, "user-2", "prod-dlq-test",
                "This product broke after one week.");

        wireMock.stubFor(post(urlEqualTo(OLLAMA_CHAT_PATH))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withFixedDelay(3_000)   // 3 s > 2 s test TimeLimiter
                        .withBody(buildOllamaResponse("NEGATIVE", 0.1, "Product broke quickly."))));

        kafkaTemplate.send(rawReviewsTopic, review.reviewId(), review);

        // Poll the DLQ directly with a raw KafkaConsumer
        try (KafkaConsumer<String, String> dlqConsumer = createDlqConsumer()) {
            await().atMost(30, SECONDS)
                    .pollInterval(Duration.ofMillis(500))
                    .until(() -> {
                        ConsumerRecords<String, String> records =
                                dlqConsumer.poll(Duration.ofMillis(300));
                        for (var record : records) {
                            if (record.key().equals(reviewId)) return true;
                        }
                        return false;
                    });
        }

        // Nothing should have been indexed in ES
        assertThat(reviewRepository.findByProductId("prod-dlq-test")).isEmpty();
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private String buildOllamaResponse(String sentiment, double botProbability, String summary) {
        // The LLM content field contains escaped JSON
        String innerJson = String.format(
                "{\\\"sentiment\\\":\\\"%s\\\",\\\"bot_probability\\\":%.2f,\\\"summary\\\":\\\"%s\\\"}",
                sentiment, botProbability, summary);
        return """
                {
                  "model": "phi3",
                  "created_at": "2024-01-01T00:00:00Z",
                  "message": { "role": "assistant", "content": "%s" },
                  "done": true,
                  "done_reason": "stop"
                }
                """.formatted(innerJson);
    }

    private KafkaConsumer<String, String> createDlqConsumer() {
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "dlq-test-consumer-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class
        ));
        consumer.subscribe(List.of(dlqTopic));
        return consumer;
    }
}
