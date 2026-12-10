package com.clickstream.api.controller;

import com.clickstream.api.dto.BatchIngestionRequest;
import com.clickstream.api.dto.EventEnvelopeRequest;
import com.clickstream.api.dto.IngestionResponses.BatchIngestionResponse;
import com.clickstream.api.dto.IngestionResponses.SingleIngestionResponse;
import com.clickstream.api.dto.IngestionResponses.SingleStatus;
import com.clickstream.api.service.EventIngestionService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST endpoints for clickstream event ingestion.
 */
@RestController
@RequestMapping("/api/v1/events")
@Tag(name = "Event Ingestion", description = "Single and batch clickstream event ingestion")
public class EventIngestionController {

    private final EventIngestionService ingestionService;

    public EventIngestionController(EventIngestionService ingestionService) {
        this.ingestionService = ingestionService;
    }

    @PostMapping
    @Operation(summary = "Ingest a single clickstream event")
    public ResponseEntity<SingleIngestionResponse> ingestSingle(@RequestBody EventEnvelopeRequest request) {
        // The service validates the envelope for HTTP and direct callers.
        SingleIngestionResponse response = ingestionService.ingestSingle(request);
        HttpStatus status = response.status() == SingleStatus.ACCEPTED ? HttpStatus.ACCEPTED : HttpStatus.OK;
        return ResponseEntity.status(status).body(response);
    }

    @PostMapping("/batch")
    @Operation(summary = "Ingest a batch of up to 500 clickstream events independently")
    public ResponseEntity<BatchIngestionResponse> ingestBatch(@Valid @RequestBody BatchIngestionRequest request) {
        BatchIngestionResponse response = ingestionService.ingestBatch(request);
        if (response.acceptedCount() == 0
                && response.duplicateCount() == 0
                && response.retryableErrorCount() > 0) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(response);
        }
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(response);
    }
}
