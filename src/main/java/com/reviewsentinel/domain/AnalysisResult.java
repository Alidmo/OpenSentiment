package com.reviewsentinel.domain;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * The structured JSON output we demand from the LLM.
 * Jackson maps "bot_probability" from the LLM JSON field to botProbability.
 */
public record AnalysisResult(
        Sentiment sentiment,
        @JsonProperty("bot_probability") double botProbability,
        String summary
) {}
