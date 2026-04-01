package com.reviewsentinel.api;

import com.reviewsentinel.domain.RawReview;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Size;

import java.util.List;

public record BatchReviewRequest(
        @NotEmpty
        @Size(max = 100, message = "Maximum 100 reviews per batch")
        @Valid
        List<RawReview> reviews
) {}
