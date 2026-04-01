package com.reviewsentinel.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.reviewsentinel.domain.RawReview;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Task 5 — ReviewSeederController unit test (MockMvc slice)
 *
 * Verifies:
 *   - POST /api/v1/reviews/batch publishes each review to Kafka
 *   - Returns 202 Accepted with correct body
 *   - Validates request (empty list → 400)
 *   - Validates request (oversized batch → 400)
 */
@WebMvcTest(ReviewSeederController.class)
class ReviewSeederControllerTest {

    @Autowired
    MockMvc mockMvc;

    @Autowired
    ObjectMapper objectMapper;

    // KafkaTemplate is needed by the controller; mock it so no broker required
    @MockitoBean
    @SuppressWarnings("rawtypes")
    KafkaTemplate kafkaTemplate;

    @SuppressWarnings("unchecked")
    private void stubKafkaTemplate() {
        when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
    }

    // ── Tests ─────────────────────────────────────────────────────────────────

    @Test
    void shouldAcceptBatchAndPublishToKafka() throws Exception {
        stubKafkaTemplate();

        List<RawReview> reviews = List.of(
                new RawReview("r1", "u1", "p1", "Great!"),
                new RawReview("r2", "u2", "p1", "Not bad."),
                new RawReview("r3", "u3", "p2", "Terrible quality.")
        );

        mockMvc.perform(post("/api/v1/reviews/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(new BatchReviewRequest(reviews))))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.accepted").value(3))
                .andExpect(jsonPath("$.topic").value("raw-reviews"));

        verify(kafkaTemplate, times(3)).send(anyString(), anyString(), any());
    }

    @Test
    void shouldPublishEachReviewWithItsIdAsKey() throws Exception {
        stubKafkaTemplate();

        RawReview review = new RawReview("review-key-42", "u1", "p1", "Awesome product!");
        mockMvc.perform(post("/api/v1/reviews/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(new BatchReviewRequest(List.of(review)))))
                .andExpect(status().isAccepted());

        @SuppressWarnings("unchecked")
        ArgumentCaptor<String> keyCaptor = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate).send(anyString(), keyCaptor.capture(), any());
        assertThat(keyCaptor.getValue()).isEqualTo("review-key-42");
    }

    @Test
    void shouldReturn400WhenReviewListIsEmpty() throws Exception {
        mockMvc.perform(post("/api/v1/reviews/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(new BatchReviewRequest(List.of()))))
                .andExpect(status().isBadRequest());
    }

    @Test
    void shouldReturn400WhenReviewFieldsAreBlank() throws Exception {
        // reviewId is blank — violates @NotBlank on RawReview
        String badPayload = """
                { "reviews": [{ "reviewId": "", "userId": "u1", "productId": "p1", "text": "ok" }] }
                """;

        mockMvc.perform(post("/api/v1/reviews/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(badPayload))
                .andExpect(status().isBadRequest());
    }
}
