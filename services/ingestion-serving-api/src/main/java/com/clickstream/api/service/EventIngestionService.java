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
import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoClientException;
import com.mongodb.MongoException;
import com.mongodb.MongoWriteConcernException;
import com.mongodb.bulk.BulkWriteError;
import com.mongodb.MongoExecutionTimeoutException;
import com.mongodb.MongoNodeIsRecoveringException;
import com.mongodb.MongoNotPrimaryException;
import com.mongodb.MongoSocketException;
import com.mongodb.MongoTimeoutException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.data.mongodb.core.BulkOperations.BulkMode;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Service;

/**
 * Coordinates validation, idempotent persistence, and storage failure semantics for ingestion.
 */
@Service
public class EventIngestionService {
    private static final int MAX_BULK_WRITE_SIZE = 16;

    private final EventEnvelopeValidator envelopeValidator;
    private final MongoTemplate mongoTemplate;
    private final ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;
    private final int maxBatchSize;
    private final ConcurrentHashMap<String, Counter> outcomeCounters = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Timer> outcomeTimers = new ConcurrentHashMap<>();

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
        BatchItemResult[] results = new BatchItemResult[rawItems.size()];
        EventDocument[] documents = new EventDocument[rawItems.size()];
        long[] starts = new long[rawItems.size()];
        Map<String, Integer> candidates = new LinkedHashMap<>();

        int accepted = 0;
        int duplicate = 0;
        int rejected = 0;
        int retryable = 0;
        boolean storageUnavailable = false;
        // Bound validation, mapping and metrics work between Mongo I/O suspension points.
        for (int start = 0; start < rawItems.size(); start += MAX_BULK_WRITE_SIZE) {
            int end = Math.min(start + MAX_BULK_WRITE_SIZE, rawItems.size());
            List<Integer> chunkIndices = new ArrayList<>(end - start);
            for (int i = start; i < end; i++) {
                JsonNode item = rawItems.get(i);
                starts[i] = System.nanoTime();
                try {
                    if (item == null || !item.isObject()) {
                        throw new EventValidationException("VALIDATION_ERROR", "Batch item must be a JSON object");
                    }
                    EventEnvelopeRequest envelope = objectMapper.treeToValue(item, EventEnvelopeRequest.class);
                    EventDocument doc = envelopeValidator.validateAndBuildDocument(envelope);
                    documents[i] = doc;
                    if (candidates.putIfAbsent(doc.getEventId(), i) == null) {
                        if (storageUnavailable) {
                            results[i] = storageResult(i, doc.getEventId(), BatchItemStatus.RETRYABLE_ERROR);
                        } else {
                            chunkIndices.add(i);
                        }
                    }
                } catch (EventValidationException ex) {
                    results[i] = new BatchItemResult(i, extractRawEventId(item),
                            BatchItemStatus.REJECTED, ex.getErrorCode(), ex.getMessage());
                } catch (JsonProcessingException | IllegalArgumentException ex) {
                    results[i] = new BatchItemResult(i, extractRawEventId(item),
                            BatchItemStatus.REJECTED, "VALIDATION_ERROR", "Malformed event item");
                }
            }

            if (!chunkIndices.isEmpty()) {
                List<EventDocument> inserts = chunkIndices.stream().map(i -> documents[i]).toList();
                Map<Integer, BulkWriteError> errors = new HashMap<>();
                boolean confirmed;
                try {
                    var result = mongoTemplate.bulkOps(BulkMode.UNORDERED, EventDocument.class)
                            .insert(inserts).execute();
                    confirmed = result.wasAcknowledged() && result.getInsertedCount() == inserts.size();
                } catch (RuntimeException ex) {
                    MongoBulkWriteException bulk = findBulkException(ex);
                    if (bulk != null) {
                        bulk.getWriteErrors().forEach(error -> errors.put(error.getIndex(), error));
                        var result = bulk.getWriteResult();
                        confirmed = bulk.getWriteConcernError() == null && result.wasAcknowledged()
                                && result.getInsertedCount() + errors.size() == inserts.size();
                    } else if (isTransientStorageFailure(ex) || ex instanceof MongoException) {
                        confirmed = false;
                    } else if (ex instanceof DataIntegrityViolationException) {
                        for (int i : chunkIndices) {
                            results[i] = storageResult(i, documents[i].getEventId(), BatchItemStatus.REJECTED);
                        }
                        confirmed = false;
                    } else {
                        throw ex;
                    }
                }
                for (int index = 0; index < chunkIndices.size(); index++) {
                    int i = chunkIndices.get(index);
                    if (results[i] != null) {
                        continue;
                    }
                    BulkWriteError error = errors.get(index);
                    BatchItemStatus status = confirmed ? BatchItemStatus.ACCEPTED : BatchItemStatus.RETRYABLE_ERROR;
                    if (error != null) {
                        if (error.getCode() == 11000 && error.getMessage().contains("index: uq_events_event_id ")) {
                            status = BatchItemStatus.DUPLICATE_IGNORED;
                        } else if (error.getCode() == 50 || error.getCode() == 262
                                || error.getCode() == 64 || error.getCode() == 91 || error.getCode() == 11600) {
                            status = BatchItemStatus.RETRYABLE_ERROR;
                        } else {
                            status = BatchItemStatus.REJECTED;
                        }
                    }
                    results[i] = storageResult(i, documents[i].getEventId(), status);
                }
                // Do not multiply an uncertain write timeout across the remaining chunks.
                storageUnavailable = !confirmed;
            }

            for (int i = start; i < end; i++) {
                EventDocument doc = documents[i];
                if (results[i] == null) {
                    BatchItemResult first = results[candidates.get(doc.getEventId())];
                    BatchItemStatus status = first.status() == BatchItemStatus.ACCEPTED
                            ? BatchItemStatus.DUPLICATE_IGNORED : first.status();
                    results[i] = storageResult(i, doc.getEventId(), status);
                }
                BatchItemStatus status = results[i].status();
                switch (status) {
                    case ACCEPTED -> accepted++;
                    case DUPLICATE_IGNORED -> duplicate++;
                    case REJECTED -> rejected++;
                    case RETRYABLE_ERROR -> retryable++;
                }
                recordOutcome(doc == null ? "unknown" : doc.getEventType(),
                        status.name().toLowerCase(Locale.ROOT), starts[i]);
            }
        }
        return new BatchIngestionResponse(rawItems.size(), accepted, duplicate, rejected, retryable,
                Arrays.asList(results));
    }

    private static BatchItemResult storageResult(int index, String eventId, BatchItemStatus status) {
        return switch (status) {
            case ACCEPTED -> new BatchItemResult(index, eventId, status, null, null);
            case DUPLICATE_IGNORED -> new BatchItemResult(index, eventId, status, null, "Duplicate event_id");
            case REJECTED -> new BatchItemResult(index, eventId, status,
                    "PERSISTENCE_REJECTED", "Document rejected by MongoDB validation");
            case RETRYABLE_ERROR -> new BatchItemResult(index, eventId, status,
                    "STORAGE_UNAVAILABLE", "MongoDB write could not be confirmed; retry with same event_id");
        };
    }

    private static MongoBulkWriteException findBulkException(Throwable ex) {
        for (Throwable cause = ex; cause != null; cause = cause.getCause()) {
            if (cause instanceof MongoBulkWriteException bulk) {
                return bulk;
            }
        }
        return null;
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
                    || cursor instanceof MongoWriteConcernException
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
        String counterKey = eventType + ":" + outcome;
        outcomeCounters.computeIfAbsent(counterKey,
                k -> meterRegistry.counter("ingestion_events_total", "event_type", eventType, "outcome", outcome))
                .increment();
        outcomeTimers.computeIfAbsent(outcome,
                k -> Timer.builder("ingestion_latency_ms")
                        .tag("outcome", outcome)
                        .publishPercentiles(0.5, 0.95, 0.99)
                        .register(meterRegistry))
                .record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
    }
}
