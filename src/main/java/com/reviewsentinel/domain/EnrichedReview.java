package com.reviewsentinel.domain;

import org.springframework.data.annotation.Id;
import org.springframework.data.elasticsearch.annotations.Document;
import org.springframework.data.elasticsearch.annotations.Field;
import org.springframework.data.elasticsearch.annotations.FieldType;

import java.time.Instant;

/**
 * Elasticsearch document.
 *
 * Index: enriched-reviews
 * Shard/replica config is minimal for local/test — tune for prod.
 */
@Document(indexName = "enriched-reviews")
public class EnrichedReview {

    @Id
    private String reviewId;

    @Field(type = FieldType.Keyword)
    private String userId;

    @Field(type = FieldType.Keyword)
    private String productId;

    @Field(type = FieldType.Text)
    private String text;

    @Field(type = FieldType.Keyword)
    private Sentiment sentiment;

    @Field(type = FieldType.Double)
    private double botProbability;

    @Field(type = FieldType.Text)
    private String summary;

    @Field(type = FieldType.Date)
    private Instant processedAt;

    // Required by Spring Data ES
    public EnrichedReview() {}

    private EnrichedReview(Builder builder) {
        this.reviewId = builder.reviewId;
        this.userId = builder.userId;
        this.productId = builder.productId;
        this.text = builder.text;
        this.sentiment = builder.sentiment;
        this.botProbability = builder.botProbability;
        this.summary = builder.summary;
        this.processedAt = builder.processedAt;
    }

    public static Builder from(RawReview raw, AnalysisResult analysis) {
        return new Builder()
                .reviewId(raw.reviewId())
                .userId(raw.userId())
                .productId(raw.productId())
                .text(raw.text())
                .sentiment(analysis.sentiment())
                .botProbability(analysis.botProbability())
                .summary(analysis.summary())
                .processedAt(Instant.now());
    }

    // ── Getters ──────────────────────────────────────────────────────────────

    public String getReviewId()       { return reviewId; }
    public String getUserId()         { return userId; }
    public String getProductId()      { return productId; }
    public String getText()           { return text; }
    public Sentiment getSentiment()   { return sentiment; }
    public double getBotProbability() { return botProbability; }
    public String getSummary()        { return summary; }
    public Instant getProcessedAt()   { return processedAt; }

    // ── Setters (needed by Spring Data ES for deserialization) ───────────────

    public void setReviewId(String reviewId)             { this.reviewId = reviewId; }
    public void setUserId(String userId)                 { this.userId = userId; }
    public void setProductId(String productId)           { this.productId = productId; }
    public void setText(String text)                     { this.text = text; }
    public void setSentiment(Sentiment sentiment)        { this.sentiment = sentiment; }
    public void setBotProbability(double botProbability) { this.botProbability = botProbability; }
    public void setSummary(String summary)               { this.summary = summary; }
    public void setProcessedAt(Instant processedAt)      { this.processedAt = processedAt; }

    // ── Builder ──────────────────────────────────────────────────────────────

    public static class Builder {
        private String reviewId;
        private String userId;
        private String productId;
        private String text;
        private Sentiment sentiment;
        private double botProbability;
        private String summary;
        private Instant processedAt = Instant.now();

        public Builder reviewId(String v)          { reviewId = v;          return this; }
        public Builder userId(String v)            { userId = v;            return this; }
        public Builder productId(String v)         { productId = v;         return this; }
        public Builder text(String v)              { text = v;              return this; }
        public Builder sentiment(Sentiment v)      { sentiment = v;         return this; }
        public Builder botProbability(double v)    { botProbability = v;    return this; }
        public Builder summary(String v)           { summary = v;           return this; }
        public Builder processedAt(Instant v)      { processedAt = v;       return this; }
        public EnrichedReview build()              { return new EnrichedReview(this); }
    }
}
