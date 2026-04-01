package com.reviewsentinel.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.reviewsentinel.domain.AnalysisResult;
import com.reviewsentinel.domain.RawReview;
import com.reviewsentinel.exception.LLMProcessingException;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.timelimiter.annotation.TimeLimiter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.chat.client.ChatClient;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;

/**
 * Calls the local Ollama LLM to analyse a raw review.
 *
 * Resilience layers (applied outermost → innermost):
 *   1. @CircuitBreaker  – tracks failure/slow-call rate; opens the breaker
 *                          when the threshold is breached.
 *   2. @TimeLimiter     – cancels the CompletableFuture if the LLM hasn't
 *                          responded within the configured deadline.
 *
 * Both annotations reference the same named instance ("llm-circuit-breaker")
 * so they share sliding-window metrics.
 *
 * Virtual-thread note: CompletableFuture.supplyAsync() is dispatched to a
 * dedicated VirtualThreadPerTaskExecutor so the blocking HTTP call parks a
 * virtual thread, not a ForkJoinPool carrier thread.
 */
@Service
public class ReviewAnalysisService {

    private static final Logger log = LoggerFactory.getLogger(ReviewAnalysisService.class);

    private static final String RESILIENCE4J_INSTANCE = "llm-circuit-breaker";

    private final ChatClient chatClient;
    private final ObjectMapper objectMapper;
    private final String promptTemplate;

    // One virtual thread per LLM call — cheap and non-blocking for carriers.
    private final Executor virtualThreadExecutor = Executors.newVirtualThreadPerTaskExecutor();

    public ReviewAnalysisService(ChatClient.Builder chatClientBuilder,
                                  ObjectMapper objectMapper) throws IOException {
        this.chatClient = chatClientBuilder.build();
        this.objectMapper = objectMapper;
        this.promptTemplate = loadPromptTemplate();
    }

    // ── Public API ────────────────────────────────────────────────────────────

    /**
     * Analyses a review asynchronously.
     *
     * Returns a CompletableFuture so Resilience4j's @TimeLimiter can cancel
     * the future (and interrupt the underlying virtual thread) when the LLM
     * exceeds the configured timeout.
     */
    @CircuitBreaker(name = RESILIENCE4J_INSTANCE, fallbackMethod = "analyzeWithFallback")
    @TimeLimiter(name = RESILIENCE4J_INSTANCE)
    public CompletableFuture<AnalysisResult> analyze(RawReview review) {
        return CompletableFuture.supplyAsync(() -> {
            log.debug("Sending review {} to LLM", review.reviewId());
            String prompt = buildPrompt(review.text());
            String rawResponse = chatClient.prompt()
                    .user(prompt)
                    .call()
                    .content();
            return parseResponse(review.reviewId(), rawResponse);
        }, virtualThreadExecutor);
    }

    // ── Fallback (invoked by @CircuitBreaker on any Throwable) ───────────────

    /**
     * Called when: TimeLimiter timeout, CircuitBreaker open, or any exception
     * from analyze(). Returns a failed future so the caller's .get() surfaces
     * LLMProcessingException, which the consumer routes to the DLQ.
     */
    public CompletableFuture<AnalysisResult> analyzeWithFallback(RawReview review, Throwable cause) {
        log.warn("LLM fallback triggered for review {}. Cause: {}", review.reviewId(), cause.getMessage());
        return CompletableFuture.failedFuture(
                new LLMProcessingException(
                        "LLM analysis failed for review: " + review.reviewId(), cause));
    }

    // ── Private helpers ───────────────────────────────────────────────────────

    private String buildPrompt(String reviewText) {
        return promptTemplate.replace("{reviewText}", reviewText);
    }

    private AnalysisResult parseResponse(String reviewId, String rawResponse) {
        // Strip markdown fences if the model ignores the "no fences" instruction
        String cleaned = rawResponse.strip();
        if (cleaned.startsWith("```")) {
            cleaned = cleaned.replaceAll("(?s)^```[a-z]*\\n?", "").replaceAll("```$", "").strip();
        }
        try {
            return objectMapper.readValue(cleaned, AnalysisResult.class);
        } catch (Exception e) {
            log.error("Failed to parse LLM JSON for review {}: {}", reviewId, cleaned);
            throw new LLMProcessingException(
                    "Malformed LLM JSON for review " + reviewId + ": " + cleaned);
        }
    }

    private static String loadPromptTemplate() throws IOException {
        var resource = new ClassPathResource("prompts/review-analysis.st");
        return resource.getContentAsString(StandardCharsets.UTF_8);
    }
}
