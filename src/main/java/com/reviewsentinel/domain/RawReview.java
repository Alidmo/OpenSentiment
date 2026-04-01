package com.reviewsentinel.domain;

import jakarta.validation.constraints.NotBlank;

/**
 * Kafka message payload for the raw-reviews topic.
 * Serialized/deserialized as JSON by Spring Kafka's JsonSerializer.
 */
public record RawReview(
        @NotBlank String reviewId,
        @NotBlank String userId,
        @NotBlank String productId,
        @NotBlank String text
) {}
