package com.reviewsentinel.repository;

import com.reviewsentinel.domain.AnalysisResult;
import com.reviewsentinel.domain.EnrichedReview;
import com.reviewsentinel.domain.RawReview;
import com.reviewsentinel.domain.Sentiment;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.elasticsearch.ElasticsearchContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Task 2 Integration Test
 *
 * Proves that EnrichedReview documents can be saved to and searched from
 * a real Elasticsearch instance managed by Testcontainers.
 *
 * No Spring Kafka / Ollama beans are needed — we disable auto-configuration
 * for those to keep the context lean and startup fast.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        // Exclude Kafka + AI auto-config so ES-only context starts quickly
        properties = {
                "spring.autoconfigure.exclude=" +
                "org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration," +
                "org.springframework.ai.autoconfigure.ollama.OllamaChatAutoConfiguration," +
                "org.springframework.ai.autoconfigure.ollama.OllamaAutoConfiguration"
        }
)
@ActiveProfiles("test")
@Testcontainers
class EnrichedReviewRepositoryIT {

    @Container
    static ElasticsearchContainer elasticsearch =
            new ElasticsearchContainer(
                    DockerImageName.parse("docker.elastic.co/elasticsearch/elasticsearch:8.17.0"))
                    .withEnv("xpack.security.enabled", "false")
                    .withEnv("xpack.security.http.ssl.enabled", "false")
                    .withEnv("ES_JAVA_OPTS", "-Xms256m -Xmx256m");

    @DynamicPropertySource
    static void configureElasticsearch(DynamicPropertyRegistry registry) {
        registry.add("spring.elasticsearch.uris",
                () -> "http://" + elasticsearch.getHttpHostAddress());
    }

    @Autowired
    EnrichedReviewRepository repository;

    // ── Test data ─────────────────────────────────────────────────────────────

    private static EnrichedReview buildReview(String id, String productId, Sentiment sentiment,
                                               double botProb) {
        RawReview raw = new RawReview(id, "user-1", productId, "Some review text");
        AnalysisResult analysis = new AnalysisResult(sentiment, botProb, "Great product.");
        return EnrichedReview.from(raw, analysis).build();
    }

    @BeforeEach
    void setUp() {
        repository.deleteAll();
    }

    @AfterEach
    void tearDown() {
        repository.deleteAll();
    }

    // ── Tests ─────────────────────────────────────────────────────────────────

    @Test
    void shouldSaveAndRetrieveByReviewId() {
        EnrichedReview saved = repository.save(
                buildReview("review-001", "prod-A", Sentiment.POSITIVE, 0.05));

        assertThat(repository.findById("review-001"))
                .isPresent()
                .hasValueSatisfying(r -> {
                    assertThat(r.getProductId()).isEqualTo("prod-A");
                    assertThat(r.getSentiment()).isEqualTo(Sentiment.POSITIVE);
                    assertThat(r.getBotProbability()).isEqualTo(0.05);
                });
    }

    @Test
    void shouldFindAllReviewsForAProduct() {
        repository.save(buildReview("rev-1", "prod-B", Sentiment.POSITIVE, 0.1));
        repository.save(buildReview("rev-2", "prod-B", Sentiment.NEGATIVE, 0.2));
        repository.save(buildReview("rev-3", "prod-C", Sentiment.POSITIVE, 0.1));

        List<EnrichedReview> results = repository.findByProductId("prod-B");

        assertThat(results).hasSize(2)
                .extracting(EnrichedReview::getReviewId)
                .containsExactlyInAnyOrder("rev-1", "rev-2");
    }

    @Test
    void shouldFilterByProductIdAndSentiment() {
        repository.save(buildReview("rev-10", "prod-D", Sentiment.POSITIVE, 0.05));
        repository.save(buildReview("rev-11", "prod-D", Sentiment.NEGATIVE, 0.15));
        repository.save(buildReview("rev-12", "prod-D", Sentiment.POSITIVE, 0.08));

        List<EnrichedReview> positives =
                repository.findByProductIdAndSentiment("prod-D", Sentiment.POSITIVE);

        assertThat(positives).hasSize(2)
                .allSatisfy(r -> assertThat(r.getSentiment()).isEqualTo(Sentiment.POSITIVE));
    }

    @Test
    void shouldDetectHighBotProbabilityReviews() {
        repository.save(buildReview("bot-1", "prod-E", Sentiment.POSITIVE, 0.92));
        repository.save(buildReview("bot-2", "prod-E", Sentiment.POSITIVE, 0.75));
        repository.save(buildReview("human-1", "prod-E", Sentiment.POSITIVE, 0.10));

        List<EnrichedReview> suspicious = repository.findByBotProbabilityGreaterThan(0.7);

        assertThat(suspicious).hasSize(2)
                .extracting(EnrichedReview::getReviewId)
                .containsExactlyInAnyOrder("bot-1", "bot-2");
    }
}
