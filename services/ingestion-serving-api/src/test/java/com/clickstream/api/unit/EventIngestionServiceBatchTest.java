package com.clickstream.api.unit;

import com.clickstream.api.config.AppProperties;
import com.clickstream.api.controller.EventIngestionController;
import com.clickstream.api.exception.GlobalExceptionHandler;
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
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.validation.beanvalidation.SpringValidatorAdapter;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class EventIngestionServiceBatchTest {

    private ObjectMapper objectMapper;
    private MongoTemplate mongoTemplate;
    private EventIngestionService service;
    private jakarta.validation.Validator beanValidator;

    @BeforeEach
    void setUp() {
        Clock fixedClock = Clock.fixed(Instant.parse("2026-12-01T10:00:00Z"), ZoneOffset.UTC);
        objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
        beanValidator = spy(Validation.buildDefaultValidatorFactory().getValidator());
        EventEnvelopeValidator envelopeValidator = new EventEnvelopeValidator(
                beanValidator,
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
    void boundedWritesKeepConfirmedItemsWhenALaterChunkTimesOut() throws Exception {
        JsonNode template = objectMapper.readTree("""
                {"event_id":"evt_chunk_0000","schema_version":"1.0","event_type":"product_view",
                 "source":"web_client","user_id":"u1","session_id":"s1",
                 "event_timestamp":"2026-12-01T09:59:50Z",
                 "payload":{"product_id":"p1","category":"Laptop","price":100.00}}
                """);
        List<JsonNode> items = new java.util.ArrayList<>();
        for (int i = 0; i < 36; i++) {
            var item = (com.fasterxml.jackson.databind.node.ObjectNode) template.deepCopy();
            item.put("event_id", "evt_chunk_" + String.format("%04d", i));
            items.add(item);
        }
        items.add(items.get(0));
        items.add(items.get(16));
        var invalid = (com.fasterxml.jackson.databind.node.ObjectNode) template.deepCopy();
        ((com.fasterxml.jackson.databind.node.ObjectNode) invalid.get("payload")).put("price", -1);
        items.add(invalid);
        BulkOperations bulk = mock(BulkOperations.class);
        when(mongoTemplate.bulkOps(BulkMode.UNORDERED, EventDocument.class)).thenReturn(bulk);
        when(bulk.insert(anyList())).thenReturn(bulk);
        when(bulk.execute()).thenAnswer(invocation -> {
                    verify(beanValidator, times(16)).validate(any(EventEnvelopeRequest.class), any(Class[].class));
                    return BulkWriteResult.acknowledged(16, 0, 0, 0, List.of(), List.of());
                })
                .thenThrow(new DataAccessResourceFailureException("later chunk unavailable"));
        var response = service.ingestBatch(new BatchIngestionRequest(items));
        assertEquals(16, response.acceptedCount());
        assertEquals(1, response.duplicateCount());
        assertEquals(21, response.retryableErrorCount());
        assertEquals(1, response.rejectedCount());
        assertEquals(BatchItemStatus.DUPLICATE_IGNORED, response.results().get(36).status());
        assertEquals(BatchItemStatus.RETRYABLE_ERROR, response.results().get(37).status());
        assertEquals(BatchItemStatus.REJECTED, response.results().get(38).status());
        verify(bulk, times(2)).insert(ArgumentMatchers.<List<Object>>argThat(chunk -> chunk.size() == 16));
        verify(bulk, times(2)).execute();
    }

    @Test
    void laterChunkBulkErrorIndicesMapBackToOriginalRequestPositions() throws Exception {
        JsonNode template = objectMapper.readTree("""
                {"event_id":"evt_offset_0000","schema_version":"1.0","event_type":"product_view",
                 "source":"web_client","user_id":"u1","session_id":"s1",
                 "event_timestamp":"2026-12-01T09:59:50Z",
                 "payload":{"product_id":"p1","category":"Laptop","price":100.00}}
                """);
        List<JsonNode> items = new java.util.ArrayList<>();
        for (int i = 0; i < 20; i++) {
            var item = (com.fasterxml.jackson.databind.node.ObjectNode) template.deepCopy();
            item.put("event_id", "evt_offset_" + String.format("%04d", i));
            items.add(item);
        }
        var duplicate = new BulkWriteError(11000, "index: uq_events_event_id dup key", new BsonDocument(), 1);
        var invalid = new BulkWriteError(121, "validation failure", new BsonDocument(), 3);
        var partial = new MongoBulkWriteException(
                BulkWriteResult.acknowledged(2, 0, 0, 0, List.of(), List.of()),
                List.of(duplicate, invalid), null, new ServerAddress(), java.util.Set.of());
        BulkOperations bulk = mock(BulkOperations.class);
        when(mongoTemplate.bulkOps(BulkMode.UNORDERED, EventDocument.class)).thenReturn(bulk);
        when(bulk.insert(anyList())).thenReturn(bulk);
        when(bulk.execute()).thenReturn(BulkWriteResult.acknowledged(16, 0, 0, 0, List.of(), List.of()))
                .thenThrow(new BulkOperationException("partial later chunk", partial));
        var response = service.ingestBatch(new BatchIngestionRequest(items));
        assertEquals(18, response.acceptedCount());
        assertEquals(1, response.duplicateCount());
        assertEquals(1, response.rejectedCount());
        assertEquals(BatchItemStatus.ACCEPTED, response.results().get(16).status());
        assertEquals(BatchItemStatus.DUPLICATE_IGNORED, response.results().get(17).status());
        assertEquals("evt_offset_0017", response.results().get(17).eventId());
        assertEquals(BatchItemStatus.ACCEPTED, response.results().get(18).status());
        assertEquals(BatchItemStatus.REJECTED, response.results().get(19).status());
    }

    @Test
    void singleHttpEnvelopeIsValidatedOnceAndInvalidInputNeverReachesMongo() throws Exception {
        var mvc = MockMvcBuilders
                .standaloneSetup(new EventIngestionController(service))
                .setControllerAdvice(new GlobalExceptionHandler(Clock.systemUTC(), new AppProperties()))
                .setValidator(new SpringValidatorAdapter(beanValidator))
                .build();
        String valid = """
                {"event_id":"evt_validate_once","schema_version":"1.0","event_type":"product_view",
                 "source":"web_client","user_id":"u1","session_id":"s1",
                 "event_timestamp":"2026-12-01T09:59:50Z",
                 "payload":{"product_id":"p1","category":"Laptop","price":100.00}}
                """;
        mvc.perform(post("/api/v1/events").contentType("application/json").content(valid))
                .andExpect(status().isAccepted());
        mvc.perform(post("/api/v1/events").contentType("application/json")
                        .content(valid.replace("\"user_id\":\"u1\"", "\"user_id\":\"\"")))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error_code").value("VALIDATION_ERROR"));
        verify(beanValidator, times(2)).validate(any(EventEnvelopeRequest.class), any(Class[].class));
        verify(mongoTemplate, times(1)).insert(any(EventDocument.class));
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
