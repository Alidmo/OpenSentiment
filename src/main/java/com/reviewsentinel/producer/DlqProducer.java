package com.reviewsentinel.producer;

import com.reviewsentinel.domain.RawReview;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Publishes unprocessable reviews to the Dead Letter Queue topic.
 * The DLQ allows a separate reprocessing job (or human operator) to
 * retry the review once the LLM is healthy again.
 */
@Component
public class DlqProducer {

    private static final Logger log = LoggerFactory.getLogger(DlqProducer.class);

    private final KafkaTemplate<String, RawReview> kafkaTemplate;
    private final String dlqTopic;

    public DlqProducer(KafkaTemplate<String, RawReview> kafkaTemplate,
                       @Value("${spring.kafka.topics.dlq}") String dlqTopic) {
        this.kafkaTemplate = kafkaTemplate;
        this.dlqTopic = dlqTopic;
    }

    public void send(RawReview review) {
        log.warn("Sending review {} to DLQ topic '{}'", review.reviewId(), dlqTopic);
        kafkaTemplate.send(dlqTopic, review.reviewId(), review)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to send review {} to DLQ: {}", review.reviewId(), ex.getMessage());
                    } else {
                        log.info("Review {} successfully sent to DLQ offset {}",
                                review.reviewId(),
                                result.getRecordMetadata().offset());
                    }
                });
    }
}
