package com.reviewsentinel.exception;

/**
 * Thrown by the ReviewAnalysisService fallback when the LLM call
 * fails (timeout, circuit open, parse error, etc.).
 *
 * The Kafka consumer catches this exception and routes the original
 * RawReview to the raw-reviews-dlq topic for later reprocessing.
 */
public class LLMProcessingException extends RuntimeException {

    public LLMProcessingException(String message, Throwable cause) {
        super(message, cause);
    }

    public LLMProcessingException(String message) {
        super(message);
    }
}
