package com.clickstream.api.unit;

import com.clickstream.api.config.AppProperties;
import com.clickstream.api.dto.BatchIngestionRequest;
import com.clickstream.api.dto.EventEnvelopeRequest;
import com.clickstream.api.dto.IngestionResponses.BatchIngestionResponse;
import com.clickstream.api.dto.IngestionResponses.BatchItemStatus;
import com.clickstream.api.exception.StorageUnavailableException;
import com.clickstream.api.model.EventDocument;
import com.clickstream.api.service.EventIngestionService;
import com.clickstream.api.validation.*;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.ServerAddress;
import com.mongodb.bulk.BulkWriteError;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.bulk.WriteConcernError;
import org.bson.BsonDocument;
import org.springframework.data.mongodb.BulkOperationException;
import org.springframework.data.mongodb.core.BulkOperations;
import org.springframework.data.mongodb.core.BulkOperations.BulkMode;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.validation.Validation;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.mockito.ArgumentMatchers;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.mongodb.core.MongoTemplate;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class EventIngestionServiceBatchTest {

    private ObjectMapper objectMapper;
    private MongoTemplate mongoTemplate;
    private EventIngestionService service;

    @BeforeEach
    void setUp() {
        Clock fixedClock = Clock.fixed(Instant.parse("2026-12-01T10:00:00Z"), ZoneOffset.UTC);
        objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
        EventEnvelopeValidator envelopeValidator = new EventEnvelopeValidator(
                Validation.buildDefaultValidatorFactory().getValidator(),
                List.of(
                        new ProductViewPayloadValidator(),
                        new SearchQueryPayloadValidator(),
                        new FilterAppliedPayloadValidator(objectMapper),
                        new AddToCartPayloadValidator(),
                        new RemoveFromCartPayloadValidator(),
                        new CheckoutStartedPayloadValidator(),
                        new CheckoutCompletedPayloadValidator()
                ),
                new AppProperties(),
                fixedClock
        );
        mongoTemplate = Mockito.mock(MongoTemplate.class);
        service = new EventIngestionService(envelopeValidator, mongoTemplate, objectMapper, new SimpleMeterRegistry(), new AppProperties());
    }

    @Test
    void batchDistinguishesAcceptedDuplicateRejectedAndRetryableError() throws Exception {
        JsonNode item0Valid = objectMapper.readTree("""
                {"event_id":"evt_batch_0001","schema_version":"1.0","event_type":"product_view",
                 "source":"web_client","user_id":"u1","session_id":"s1","event_timestamp":"2026-12-01T09:59:50Z",
                 "payload":{"product_id":"p1","category":"Laptop","price":100.00}}""");
        JsonNode item1Dup = objectMapper.readTree("""
                {"event_id":"evt_batch_0002","schema_version":"1.0","event_type":"product_view",
                 "source":"web_client","user_id":"u1","session_id":"s1","event_timestamp":"2026-12-01T09:59:51Z",
                 "payload":{"product_id":"p1","category":"Laptop","price":100.00}}""");
        JsonNode item2Timeout = objectMapper.readTree("""
                {"event_id":"evt_batch_0003","schema_version":"1.0","event_type":"product_view",
                 "source":"web_client","user_id":"u1","session_id":"s1","event_timestamp":"2026-12-01T09:59:52Z",
                 "payload":{"product_id":"p2","category":"Laptop","price":200.00}}""");
        JsonNode item3ValidAfterFailure = objectMapper.readTree("""
                {"event_id":"evt_batch_0004","schema_version":"1.0","event_type":"product_view",
                 "source":"web_client","user_id":"u1","session_id":"s1","event_timestamp":"2026-12-01T09:59:53Z",
                 "payload":{"product_id":"p3","category":"Laptop","price":300.00}}""");
        JsonNode item4InvalidAfterFailure = objectMapper.readTree("""
                {"event_id":"evt_batch_0005","schema_version":"1.0","event_type":"product_view",
                 "source":"web_client","user_id":"u1","session_id":"s1","event_timestamp":"2026-12-01T09:59:54Z",
                 "payload":{"product_id":"p4","category":"Laptop","price":-5.00}}""");

        var duplicate = new BulkWriteError(11000, "index: uq_events_event_id dup key", new BsonDocument(), 1);
        var timeout = new BulkWriteError(50, "time limit", new BsonDocument(), 2);
        var rejected = new BulkWriteError(121, "validation failure", new BsonDocument(), 3);
        var driver = new MongoBulkWriteException(BulkWriteResult.acknowledged(1, 0, 0, 0, List.of(), List.of()),
                List.of(duplicate, timeout, rejected), null, new ServerAddress(), java.util.Set.of());
        BulkOperations bulk = mock(BulkOperations.class);
        when(mongoTemplate.bulkOps(BulkMode.UNORDERED, EventDocument.class)).thenReturn(bulk);
        when(bulk.insert(anyList())).thenReturn(bulk);
        when(bulk.execute()).thenThrow(new BulkOperationException("partial error", driver));

        BatchIngestionResponse resp = service.ingestBatch(
                new BatchIngestionRequest(List.of(item0Valid, item1Dup, item2Timeout, item3ValidAfterFailure, item4InvalidAfterFailure)));

        assertEquals(5, resp.totalReceived());
        assertEquals(1, resp.acceptedCount());
        assertEquals(1, resp.duplicateCount());
        assertEquals(2, resp.rejectedCount());
        assertEquals(1, resp.retryableErrorCount());

        assertEquals(BatchItemStatus.ACCEPTED, resp.results().get(0).status());
        assertEquals(BatchItemStatus.DUPLICATE_IGNORED, resp.results().get(1).status());
        assertEquals(BatchItemStatus.RETRYABLE_ERROR, resp.results().get(2).status());
        assertEquals("evt_batch_0003", resp.results().get(2).eventId());
        assertEquals(BatchItemStatus.REJECTED, resp.results().get(3).status());
        assertEquals("evt_batch_0004", resp.results().get(3).eventId());
        assertEquals(BatchItemStatus.REJECTED, resp.results().get(4).status());
        verify(bulk).insert(ArgumentMatchers.<List<Object>>argThat(items -> items.size() == 4));
    }

    @Test
    void writeConcernFailureLeavesUnconfirmedInsertsAndTheirDuplicatesRetryable() throws Exception {
        JsonNode item = objectMapper.readTree("""
                {"event_id":"evt_concern_01","schema_version":"1.0","event_type":"product_view",
                 "source":"web_client","user_id":"u1","session_id":"s1","event_timestamp":"2026-12-01T09:59:50Z",
                 "payload":{"product_id":"p1","category":"Laptop","price":100.00}}""");
        var concern = new WriteConcernError(64, "WriteConcernFailed", "unconfirmed", new BsonDocument());
        var driver = new MongoBulkWriteException(BulkWriteResult.acknowledged(1, 0, 0, 0, List.of(), List.of()),
                List.of(), concern, new ServerAddress(), java.util.Set.of());
        BulkOperations bulk = mock(BulkOperations.class);
        when(mongoTemplate.bulkOps(BulkMode.UNORDERED, EventDocument.class)).thenReturn(bulk);
        when(bulk.insert(anyList())).thenReturn(bulk);
        when(bulk.execute()).thenThrow(new org.springframework.dao.DataIntegrityViolationException("concern", driver));
        var result = service.ingestBatch(new BatchIngestionRequest(List.of(item, item)));
        assertEquals(2, result.retryableErrorCount());
        assertEquals(0, result.duplicateCount());
        assertEquals(0, result.acceptedCount());
    }

    @Test
    void singleEventThrowsStorageUnavailableOnMongoTimeout() throws Exception {
        EventEnvelopeRequest req = objectMapper.readValue("""
                {"event_id":"evt_single_timeout","schema_version":"1.0","event_type":"product_view",
                 "source":"web_client","user_id":"u1","session_id":"s1","event_timestamp":"2026-12-01T09:59:50Z",
                 "payload":{"product_id":"p1","category":"Laptop","price":100.00}}""", EventEnvelopeRequest.class);

        when(mongoTemplate.insert(any(EventDocument.class)))
                .thenThrow(new DataAccessResourceFailureException("timeout", new MongoTimeoutException("down")));

        assertThrows(StorageUnavailableException.class, () -> service.ingestSingle(req));
    }
}
