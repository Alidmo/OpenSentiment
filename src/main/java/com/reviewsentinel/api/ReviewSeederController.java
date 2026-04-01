package com.reviewsentinel.api;

import com.reviewsentinel.domain.RawReview;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/**
 * Simple ingestion endpoint for manual pipeline testing.
 *
 * POST /api/v1/reviews/batch
 * Body: { "reviews": [ { "reviewId": "...", "userId": "...", "productId": "...", "text": "..." } ] }
 *
 * Each review is published to the raw-reviews Kafka topic, which triggers
 * the full pipeline: LLM analysis → Elasticsearch indexing (or DLQ fallback).
 */
@RestController
@RequestMapping("/api/v1/reviews")
public class ReviewSeederController {

    private static final Logger log = LoggerFactory.getLogger(ReviewSeederController.class);

    private final KafkaTemplate<String, RawReview> kafkaTemplate;
    private final String rawReviewsTopic;

    public ReviewSeederController(KafkaTemplate<String, RawReview> kafkaTemplate,
                                   @Value("${spring.kafka.topics.raw-reviews}") String rawReviewsTopic) {
        this.kafkaTemplate = kafkaTemplate;
        this.rawReviewsTopic = rawReviewsTopic;
    }

    @PostMapping("/batch")
    public ResponseEntity<Map<String, Object>> ingestBatch(
            @Valid @RequestBody BatchReviewRequest request) {

        List<RawReview> reviews = request.reviews();
        log.info("Seeding {} reviews to topic '{}'", reviews.size(), rawReviewsTopic);

        reviews.forEach(review ->
                kafkaTemplate.send(rawReviewsTopic, review.reviewId(), review)
        );

        return ResponseEntity.accepted().body(Map.of(
                "accepted", reviews.size(),
                "topic", rawReviewsTopic
        ));
    }
}
