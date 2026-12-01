package com.clickstream.api.service;

import com.clickstream.api.config.AppProperties;
import com.clickstream.api.dto.BatchIngestionRequest;
import com.clickstream.api.dto.EventEnvelopeRequest;
import com.clickstream.api.dto.IngestionResponses.BatchIngestionResponse;
import com.clickstream.api.dto.IngestionResponses.BatchItemResult;
import com.clickstream.api.dto.IngestionResponses.BatchItemStatus;
import com.clickstream.api.dto.IngestionResponses.SingleIngestionResponse;
import com.clickstream.api.dto.IngestionResponses.SingleStatus;
import com.clickstream.api.exception.EventValidationException;
import com.clickstream.api.exception.StorageUnavailableException;
import com.clickstream.api.model.EventDocument;
import com.clickstream.api.validation.EventEnvelopeValidator;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.MongoClientException;
import com.mongodb.MongoExecutionTimeoutException;
import com.mongodb.MongoNodeIsRecoveringException;
import com.mongodb.MongoNotPrimaryException;
import com.mongodb.MongoSocketException;
import com.mongodb.MongoTimeoutException;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Service;

/**
 * Coordinates validation, idempotent persistence, and storage failure semantics for ingestion.
 */
@Service
public class EventIngestionService {

    private final EventEnvelopeValidator envelopeValidator;
    private final MongoTemplate mongoTemplate;
    private final ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;
    private final int maxBatchSize;

    public EventIngestionService(
            EventEnvelopeValidator envelopeValidator,
            MongoTemplate mongoTemplate,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry,
            AppProperties properties) {
        this.envelopeValidator = envelopeValidator;
        this.mongoTemplate = mongoTemplate;
        this.objectMapper = objectMapper;
        this.meterRegistry = meterRegistry;
        this.maxBatchSize = properties.getIngestion().getMaxBatchSize();
    }

    public SingleIngestionResponse ingestSingle(EventEnvelopeRequest request) {
        long startNanos = System.nanoTime();
        EventDocument doc = envelopeValidator.validateAndBuildDocument(request);
        try {
            mongoTemplate.insert(doc);
            recordOutcome(doc.getEventType(), "accepted", startNanos);
            return new SingleIngestionResponse(SingleStatus.ACCEPTED, doc.getEventId(), doc.getIngestedAt());
        } catch (DuplicateKeyException ex) {
            Instant existingIngestedAt = findExistingIngestedAt(doc.getEventId(), doc.getIngestedAt());
            recordOutcome(doc.getEventType(), "duplicate_ignored", startNanos);
            return new SingleIngestionResponse(SingleStatus.DUPLICATE_IGNORED, doc.getEventId(), existingIngestedAt);
        } catch (RuntimeException ex) {
            if (isTransientStorageFailure(ex)) {
                recordOutcome(doc.getEventType(), "retryable_error", startNanos);
                throw new StorageUnavailableException(
                        "MongoDB write timed out or unavailable; retry with same event_id", ex);
            }
            throw ex;
        }
    }

    public BatchIngestionResponse ingestBatch(BatchIngestionRequest request) {
        List<JsonNode> rawItems = request.events();
        if (rawItems.size() > maxBatchSize) {
            throw new EventValidationException(
                    "VALIDATION_ERROR",
                    "events batch size exceeds configured limit of " + maxBatchSize);
        }
        List<BatchItemResult> results = new ArrayList<>(rawItems.size());

        int accepted = 0;
        int duplicate = 0;
        int rejected = 0;
        int retryableError = 0;
        boolean storageUnavailable = false;

        for (int i = 0; i < rawItems.size(); i++) {
            JsonNode itemNode = rawItems.get(i);
            String rawEventId = extractRawEventId(itemNode);
            long startNanos = System.nanoTime();

            EventDocument doc;
            try {
                if (itemNode == null || !itemNode.isObject()) {
                    throw new EventValidationException("VALIDATION_ERROR", "Batch item must be a JSON object");
                }
                EventEnvelopeRequest envelope = objectMapper.treeToValue(itemNode, EventEnvelopeRequest.class);
                doc = envelopeValidator.validateAndBuildDocument(envelope);
            } catch (EventValidationException ex) {
                rejected++;
                recordOutcome("unknown", "rejected", startNanos);
                results.add(new BatchItemResult(
                        i, rawEventId, BatchItemStatus.REJECTED, ex.getErrorCode(), ex.getMessage()));
                continue;
            } catch (JsonProcessingException | IllegalArgumentException ex) {
                rejected++;
                recordOutcome("unknown", "rejected", startNanos);
                String msg = ex.getMessage() != null ? ex.getMessage() : "Malformed event item";
                results.add(new BatchItemResult(
                        i, rawEventId, BatchItemStatus.REJECTED, "VALIDATION_ERROR", msg));
                continue;
            }

            if (storageUnavailable) {
                retryableError++;
                recordOutcome(doc.getEventType(), "retryable_error", startNanos);
                results.add(new BatchItemResult(
                        i, doc.getEventId(), BatchItemStatus.RETRYABLE_ERROR,
                        "STORAGE_UNAVAILABLE", "MongoDB unavailable during batch; retry with same event_id"));
                continue;
            }

            try {
                mongoTemplate.insert(doc);
                accepted++;
                recordOutcome(doc.getEventType(), "accepted", startNanos);
                results.add(new BatchItemResult(
                        i, doc.getEventId(), BatchItemStatus.ACCEPTED, null, null));
            } catch (DuplicateKeyException ex) {
                duplicate++;
                recordOutcome(doc.getEventType(), "duplicate_ignored", startNanos);
                results.add(new BatchItemResult(
                        i, doc.getEventId(), BatchItemStatus.DUPLICATE_IGNORED, null, "Duplicate event_id"));
            } catch (RuntimeException ex) {
                if (isTransientStorageFailure(ex)) {
                    storageUnavailable = true;
                    retryableError++;
                    recordOutcome(doc.getEventType(), "retryable_error", startNanos);
                    results.add(new BatchItemResult(
                            i, doc.getEventId(), BatchItemStatus.RETRYABLE_ERROR,
                            "STORAGE_UNAVAILABLE", "MongoDB write timed out; retry with same event_id"));
                } else {
                    rejected++;
                    recordOutcome(doc.getEventType(), "rejected", startNanos);
                    results.add(new BatchItemResult(
                            i, doc.getEventId(), BatchItemStatus.REJECTED,
                            "PERSISTENCE_REJECTED", "Document rejected by MongoDB validation"));
                }
            }
        }

        return new BatchIngestionResponse(
                rawItems.size(),
                accepted,
                duplicate,
                rejected,
                retryableError,
                results
        );
    }

    private Instant findExistingIngestedAt(String eventId, Instant fallback) {
        try {
            Query query = Query.query(Criteria.where("event_id").is(eventId));
            query.fields().include("ingested_at");
            EventDocument existing = mongoTemplate.findOne(query, EventDocument.class);
            return existing != null && existing.getIngestedAt() != null ? existing.getIngestedAt() : fallback;
        } catch (RuntimeException ex) {
            return fallback;
        }
    }

    private static String extractRawEventId(JsonNode itemNode) {
        if (itemNode != null && itemNode.isObject()) {
            JsonNode idNode = itemNode.get("event_id");
            if (idNode != null && idNode.isTextual()) {
                return idNode.asText();
            }
        }
        return null;
    }

    public static boolean isTransientStorageFailure(Throwable ex) {
        Throwable cursor = ex;
        while (cursor != null) {
            if (cursor instanceof DataAccessResourceFailureException
                    || cursor instanceof TransientDataAccessException
                    || cursor instanceof MongoTimeoutException
                    || cursor instanceof MongoSocketException
                    || cursor instanceof MongoNodeIsRecoveringException
                    || cursor instanceof MongoNotPrimaryException
                    || cursor instanceof MongoExecutionTimeoutException
                    || cursor instanceof MongoClientException) {
                return true;
            }
            cursor = cursor.getCause();
        }
        return false;
    }

    private void recordOutcome(String eventType, String outcome, long startNanos) {
        meterRegistry.counter("ingestion_events_total", "event_type", eventType, "outcome", outcome).increment();
        Timer.builder("ingestion_latency_ms")
                .tag("outcome", outcome)
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry)
                .record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
    }
}
