package com.clickstream.api.dto;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.util.List;

/**
 * Batch request wrapper holding raw JSON event nodes so each item validates independently.
 */
public record BatchIngestionRequest(
        @NotNull(message = "events array is required")
        @Size(min = 1, max = 500, message = "events batch size must be between 1 and 500")
        List<JsonNode> events
) {}
