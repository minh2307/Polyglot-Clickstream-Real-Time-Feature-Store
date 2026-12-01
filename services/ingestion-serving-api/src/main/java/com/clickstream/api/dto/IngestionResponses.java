package com.clickstream.api.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import java.util.List;

/**
 * Response DTOs for single-event, batch-event, and unified API error responses.
 */
public final class IngestionResponses {

    private IngestionResponses() {}

    public enum SingleStatus {
        ACCEPTED,
        DUPLICATE_IGNORED
    }

    public enum BatchItemStatus {
        ACCEPTED,
        DUPLICATE_IGNORED,
        REJECTED,
        RETRYABLE_ERROR
    }

    public record SingleIngestionResponse(
            SingleStatus status,
            @JsonProperty("event_id") String eventId,
            @JsonProperty("ingested_at") Instant ingestedAt
    ) {}

    public record BatchItemResult(
            int index,
            @JsonProperty("event_id") String eventId,
            BatchItemStatus status,
            @JsonProperty("error_code") String errorCode,
            String message
    ) {}

    public record BatchIngestionResponse(
            @JsonProperty("total_received") int totalReceived,
            @JsonProperty("accepted_count") int acceptedCount,
            @JsonProperty("duplicate_count") int duplicateCount,
            @JsonProperty("rejected_count") int rejectedCount,
            @JsonProperty("retryable_error_count") int retryableErrorCount,
            List<BatchItemResult> results
    ) {}

    public record FieldErrorDetail(String field, String reason) {}

    public record ApiErrorResponse(
            Instant timestamp,
            int status,
            @JsonProperty("error_code") String errorCode,
            String message,
            @JsonProperty("field_errors") List<FieldErrorDetail> fieldErrors,
            String path
    ) {}
}
