package com.reviewsentinel.consumer;

import com.reviewsentinel.domain.EnrichedReview;
import com.reviewsentinel.domain.RawReview;
import com.reviewsentinel.exception.LLMProcessingException;
import com.reviewsentinel.producer.DlqProducer;
import com.reviewsentinel.repository.EnrichedReviewRepository;
import com.reviewsentinel.service.ReviewAnalysisService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;

/**
 * Kafka consumer: raw-reviews → LLM analysis → Elasticsearch.
 *
 * Failure path: if the LLM is unavailable or times out, the Resilience4j
 * fallback raises LLMProcessingException, and this listener routes the
 * original message to the DLQ for later reprocessing.
 *
 * Because spring.threads.virtual.enabled=true, each invocation of
 * onRawReview() runs on a virtual thread. Calling .get() on the
 * CompletableFuture parks that virtual thread cheaply — no platform
 * thread starvation.
 */
@Component
public class ReviewPipelineConsumer {

    private static final Logger log = LoggerFactory.getLogger(ReviewPipelineConsumer.class);

    private final ReviewAnalysisService analysisService;
    private final EnrichedReviewRepository reviewRepository;
    private final DlqProducer dlqProducer;

    public ReviewPipelineConsumer(ReviewAnalysisService analysisService,
                                   EnrichedReviewRepository reviewRepository,
                                   DlqProducer dlqProducer) {
        this.analysisService = analysisService;
        this.reviewRepository = reviewRepository;
        this.dlqProducer = dlqProducer;
    }

    @KafkaListener(
            topics = "${spring.kafka.topics.raw-reviews}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onRawReview(RawReview review) {
        log.info("Received review {} from Kafka", review.reviewId());
        try {
            var analysis = analysisService.analyze(review).get();

            EnrichedReview enriched = EnrichedReview.from(review, analysis).build();
            reviewRepository.save(enriched);

            log.info("Review {} indexed — sentiment={}, botProbability={}",
                    review.reviewId(), analysis.sentiment(), analysis.botProbability());

        } catch (ExecutionException e) {
            handleProcessingFailure(review, e.getCause() != null ? e.getCause() : e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            handleProcessingFailure(review, e);
        } catch (LLMProcessingException e) {
            handleProcessingFailure(review, e);
        }
    }

    private void handleProcessingFailure(RawReview review, Throwable cause) {
        log.warn("Pipeline failure for review {} ({}): routing to DLQ",
                review.reviewId(), cause.getMessage());
        dlqProducer.send(review);
    }
}
