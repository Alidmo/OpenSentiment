package com.reviewsentinel.repository;

import com.reviewsentinel.domain.EnrichedReview;
import com.reviewsentinel.domain.Sentiment;
import org.springframework.data.elasticsearch.repository.ElasticsearchRepository;

import java.util.List;

public interface EnrichedReviewRepository extends ElasticsearchRepository<EnrichedReview, String> {

    List<EnrichedReview> findByProductId(String productId);

    List<EnrichedReview> findByProductIdAndSentiment(String productId, Sentiment sentiment);

    List<EnrichedReview> findByBotProbabilityGreaterThan(double threshold);
}
