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
import com.mongodb.MongoTimeoutException;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.validation.Validation;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DuplicateKeyException;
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
    void batchDistinguishesAcceptedDuplicateRejectedAndRetryableErrorWithFailFast() throws Exception {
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

        when(mongoTemplate.insert(any(EventDocument.class))).thenAnswer(inv -> {
            EventDocument doc = inv.getArgument(0);
            return switch (doc.getEventId()) {
                case "evt_batch_0001" -> doc;
                case "evt_batch_0002" -> throw new DuplicateKeyException("dup");
                case "evt_batch_0003" -> throw new DataAccessResourceFailureException(
                        "timeout", new MongoTimeoutException("Timed out"));
                default -> fail("insert should not be called after storage failure: " + doc.getEventId());
            };
        });

        BatchIngestionResponse resp = service.ingestBatch(
                new BatchIngestionRequest(List.of(item0Valid, item1Dup, item2Timeout, item3ValidAfterFailure, item4InvalidAfterFailure)));

        assertEquals(5, resp.totalReceived());
        assertEquals(1, resp.acceptedCount());
        assertEquals(1, resp.duplicateCount());
        assertEquals(1, resp.rejectedCount());
        assertEquals(2, resp.retryableErrorCount());

        assertEquals(BatchItemStatus.ACCEPTED, resp.results().get(0).status());
        assertEquals(BatchItemStatus.DUPLICATE_IGNORED, resp.results().get(1).status());
        assertEquals(BatchItemStatus.RETRYABLE_ERROR, resp.results().get(2).status());
        assertEquals("evt_batch_0003", resp.results().get(2).eventId());
        assertEquals(BatchItemStatus.RETRYABLE_ERROR, resp.results().get(3).status());
        assertEquals("evt_batch_0004", resp.results().get(3).eventId());
        assertEquals(BatchItemStatus.REJECTED, resp.results().get(4).status());
        verify(mongoTemplate, times(3)).insert(any(EventDocument.class));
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
