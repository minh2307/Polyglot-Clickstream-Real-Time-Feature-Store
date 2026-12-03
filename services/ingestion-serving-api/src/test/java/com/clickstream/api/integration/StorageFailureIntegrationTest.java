package com.clickstream.api.integration;

import com.clickstream.api.dto.IngestionResponses.ApiErrorResponse;
import com.clickstream.api.dto.IngestionResponses.BatchIngestionResponse;
import com.clickstream.api.dto.IngestionResponses.BatchItemStatus;
import com.clickstream.api.model.EventDocument;
import com.mongodb.MongoTimeoutException;
import com.mongodb.MongoBulkWriteException;
import com.mongodb.ServerAddress;
import com.mongodb.bulk.BulkWriteError;
import com.mongodb.bulk.BulkWriteResult;
import java.util.List;
import org.bson.BsonDocument;
import org.springframework.data.mongodb.BulkOperationException;
import org.springframework.data.mongodb.core.BulkOperations;
import org.springframework.data.mongodb.core.BulkOperations.BulkMode;
import java.time.Instant;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class StorageFailureIntegrationTest {

    private static final String TEST_DB_NAME = "clickstream_fail_it_db";
    private static String effectiveMongoUri;

    @Autowired
    private TestRestTemplate restTemplate;

    @MockitoSpyBean
    private MongoTemplate mongoTemplate;

    @DynamicPropertySource
    static void mongoProperties(DynamicPropertyRegistry registry) {
        if (effectiveMongoUri == null) {
            effectiveMongoUri = TestMongoSchemaSupport.resolveAndInit(TEST_DB_NAME);
        }
        registry.add("spring.data.mongodb.uri", () -> effectiveMongoUri);
    }

    @BeforeAll
    static void init() {
        if (effectiveMongoUri == null) {
            effectiveMongoUri = TestMongoSchemaSupport.resolveAndInit(TEST_DB_NAME);
        }
    }

    @AfterAll
    static void cleanup() {
        TestMongoSchemaSupport.cleanup(effectiveMongoUri, TEST_DB_NAME);
    }

    @Test
    void returns503OnSingleAndAllFailedBatchWithoutFalseAccepted() {
        String ts = Instant.now().minusSeconds(5).toString();
        doThrow(new DataAccessResourceFailureException("timeout", new MongoTimeoutException("Simulated timeout")))
                .when(mongoTemplate).insert(any(EventDocument.class));

        doThrow(new DataAccessResourceFailureException("timeout", new MongoTimeoutException("Simulated timeout")))
                .when(mongoTemplate).bulkOps(BulkMode.UNORDERED, EventDocument.class);
        try {
            HttpHeaders headers = new HttpHeaders();
            headers.setContentType(MediaType.APPLICATION_JSON);

            String singleJson = """
                    {"event_id":"evt_fail_single_1","schema_version":"1.0","event_type":"product_view","source":"web_client",
                     "user_id":"u1","session_id":"s1","event_timestamp":"%s",
                     "payload":{"product_id":"p1","category":"Laptop","price":100.00}}""".formatted(ts);
            ResponseEntity<ApiErrorResponse> singleResp = restTemplate.postForEntity(
                    "/api/v1/events", new HttpEntity<>(singleJson, headers), ApiErrorResponse.class);
            assertEquals(HttpStatus.SERVICE_UNAVAILABLE, singleResp.getStatusCode());
            assertEquals("STORAGE_UNAVAILABLE", singleResp.getBody().errorCode());

            String batchJson = """
                    {
                      "events": [
                        {"event_id":"evt_fail_b_1","schema_version":"1.0","event_type":"product_view","source":"web_client",
                         "user_id":"u1","session_id":"s1","event_timestamp":"%s",
                         "payload":{"product_id":"p1","category":"Laptop","price":100.00}},
                        {"event_id":"evt_fail_b_2","schema_version":"1.0","event_type":"product_view","source":"web_client",
                         "user_id":"u1","session_id":"s1","event_timestamp":"%s",
                         "payload":{"product_id":"p2","category":"Laptop","price":200.00}}
                      ]
                    }
                    """.formatted(ts, ts);
            ResponseEntity<BatchIngestionResponse> batchResp = restTemplate.postForEntity(
                    "/api/v1/events/batch", new HttpEntity<>(batchJson, headers), BatchIngestionResponse.class);
            assertEquals(HttpStatus.SERVICE_UNAVAILABLE, batchResp.getStatusCode());
            assertEquals(0, batchResp.getBody().acceptedCount());
            assertEquals(2, batchResp.getBody().retryableErrorCount());
            assertEquals(BatchItemStatus.RETRYABLE_ERROR, batchResp.getBody().results().get(0).status());
            assertEquals("evt_fail_b_1", batchResp.getBody().results().get(0).eventId());

            // Mixed REJECTED + RETRYABLE_ERROR (0 accepted, 0 duplicate) -> 503
            String mixedFailJson = """
                    {
                      "events": [
                        {"event_id":"evt_fail_bad_1","schema_version":"1.0","event_type":"cart_abandon","source":"web_client",
                         "user_id":"u1","session_id":"s1","event_timestamp":"%s","payload":{"item_count":1}},
                        {"event_id":"evt_fail_b_3","schema_version":"1.0","event_type":"product_view","source":"web_client",
                         "user_id":"u1","session_id":"s1","event_timestamp":"%s",
                         "payload":{"product_id":"p3","category":"Laptop","price":300.00}}
                      ]
                    }
                    """.formatted(ts, ts);
            ResponseEntity<BatchIngestionResponse> mixedFailResp = restTemplate.postForEntity(
                    "/api/v1/events/batch", new HttpEntity<>(mixedFailJson, headers), BatchIngestionResponse.class);
            assertEquals(HttpStatus.SERVICE_UNAVAILABLE, mixedFailResp.getStatusCode());
            assertEquals(1, mixedFailResp.getBody().rejectedCount());
            assertEquals(1, mixedFailResp.getBody().retryableErrorCount());
            assertEquals(BatchItemStatus.REJECTED, mixedFailResp.getBody().results().get(0).status());
            assertEquals(BatchItemStatus.RETRYABLE_ERROR, mixedFailResp.getBody().results().get(1).status());
        } finally {
            reset(mongoTemplate);
        }

        // Partial ACCEPTED + RETRYABLE_ERROR -> 202 Accepted with per-item summary
        BulkOperations bulk = mock(BulkOperations.class);
        doReturn(bulk).when(mongoTemplate).bulkOps(BulkMode.UNORDERED, EventDocument.class);
        when(bulk.insert(anyList())).thenAnswer(invocation -> {
            List<EventDocument> items = invocation.getArgument(0);
            mongoTemplate.insert(items.getFirst());
            return bulk;
        });
        var timeout = new BulkWriteError(50, "timeout", new BsonDocument(), 1);
        var driver = new MongoBulkWriteException(BulkWriteResult.acknowledged(1, 0, 0, 0, List.of(), List.of()),
                List.of(timeout), null, new ServerAddress(), java.util.Set.of());
        when(bulk.execute()).thenThrow(new BulkOperationException("partial timeout", driver));
        try {
            HttpHeaders headers = new HttpHeaders();
            headers.setContentType(MediaType.APPLICATION_JSON);
            String partialJson = """
                    {
                      "events": [
                        {"event_id":"evt_partial_1","schema_version":"1.0","event_type":"product_view","source":"web_client",
                         "user_id":"u1","session_id":"s1","event_timestamp":"%s",
                         "payload":{"product_id":"p1","category":"Laptop","price":100.00}},
                        {"event_id":"evt_partial_2","schema_version":"1.0","event_type":"product_view","source":"web_client",
                         "user_id":"u1","session_id":"s1","event_timestamp":"%s",
                         "payload":{"product_id":"p2","category":"Laptop","price":200.00}}
                      ]
                    }
                    """.formatted(ts, ts);
            ResponseEntity<BatchIngestionResponse> partialResp = restTemplate.postForEntity(
                    "/api/v1/events/batch", new HttpEntity<>(partialJson, headers), BatchIngestionResponse.class);
            assertEquals(HttpStatus.ACCEPTED, partialResp.getStatusCode());
            assertEquals(1, partialResp.getBody().acceptedCount());
            assertEquals(1, partialResp.getBody().retryableErrorCount());
            assertEquals(BatchItemStatus.ACCEPTED, partialResp.getBody().results().get(0).status());
            assertEquals(BatchItemStatus.RETRYABLE_ERROR, partialResp.getBody().results().get(1).status());
        } finally {
            reset(mongoTemplate);
        }
    }
}
