package com.clickstream.api.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.time.Instant;

/**
 * Canonical clickstream event envelope received by the public ingestion API.
 */
public record EventEnvelopeRequest(
        @JsonProperty("event_id")
        @NotBlank(message = "event_id is required")
        @Pattern(regexp = "^evt_[a-zA-Z0-9_-]{8,64}$", message = "event_id must match ^evt_[a-zA-Z0-9_-]{8,64}$")
        String eventId,

        @JsonProperty("schema_version")
        @NotBlank(message = "schema_version is required")
        @Pattern(regexp = "^[0-9]+\\.[0-9]+$", message = "schema_version must follow MAJOR.MINOR format")
        String schemaVersion,

        @JsonProperty("event_type")
        @NotNull(message = "event_type is required")
        EventType eventType,

        @NotNull(message = "source is required")
        EventSource source,

        @JsonProperty("user_id")
        @NotBlank(message = "user_id is required")
        @Size(max = 128, message = "user_id must be at most 128 characters")
        String userId,

        @JsonProperty("session_id")
        @NotBlank(message = "session_id is required")
        @Size(max = 128, message = "session_id must be at most 128 characters")
        String sessionId,

        @JsonProperty("event_timestamp")
        @NotNull(message = "event_timestamp is required")
        Instant eventTimestamp,

        @NotNull(message = "payload is required")
        JsonNode payload,

        @Valid
        EventContextDto context
) {}
