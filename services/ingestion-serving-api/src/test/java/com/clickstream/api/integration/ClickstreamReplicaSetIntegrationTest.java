package com.clickstream.api.integration;

import com.clickstream.api.dto.IngestionResponses.ApiErrorResponse;
import com.clickstream.api.dto.IngestionResponses.BatchIngestionResponse;
import com.clickstream.api.dto.IngestionResponses.BatchItemStatus;
import com.clickstream.api.dto.IngestionResponses.SingleIngestionResponse;
import com.clickstream.api.dto.IngestionResponses.SingleStatus;
import com.mongodb.MongoWriteException;
import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import java.io.ByteArrayInputStream;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ClickstreamReplicaSetIntegrationTest {

    private static final String TEST_DB_NAME = "clickstream_it_db";
    private static String effectiveMongoUri;

    @LocalServerPort
    private int port;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private MongoTemplate mongoTemplate;

    @DynamicPropertySource
    static void mongoProperties(DynamicPropertyRegistry registry) {
        if (effectiveMongoUri == null) {
            effectiveMongoUri = TestMongoSchemaSupport.resolveAndInit(TEST_DB_NAME);
        }
        registry.add("spring.data.mongodb.uri", () -> effectiveMongoUri);
    }

    @BeforeAll
    static void initReplicaSetSchema() {
        if (effectiveMongoUri == null) {
            effectiveMongoUri = TestMongoSchemaSupport.resolveAndInit(TEST_DB_NAME);
        }
    }

    @AfterAll
    static void cleanup() {
        TestMongoSchemaSupport.cleanup(effectiveMongoUri, TEST_DB_NAME);
    }

    @BeforeEach
    void clearEvents() {
        mongoTemplate.getCollection("events").deleteMany(new Document());
    }

    @Test
    void changeStreamReceivesInsertedEventOnReplicaSetPrimary() {
        try (MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor =
                     mongoTemplate.getCollection("events").watch().cursor()) {
            String ts = Instant.now().minusSeconds(5).toString();
            String body = """
                    {
                      "event_id": "evt_cdc_probe_001",
                      "schema_version": "1.0",
                      "event_type": "product_view",
                      "source": "web_client",
                      "user_id": "user_cdc",
                      "session_id": "sess_cdc",
                      "event_timestamp": "%s",
                      "payload": { "product_id": "laptop_001", "category": "Laptop", "price": 18500000.00 }
                    }
                    """.formatted(ts);
            ResponseEntity<SingleIngestionResponse> resp = postJson("/api/v1/events", body, SingleIngestionResponse.class);
            assertEquals(HttpStatus.ACCEPTED, resp.getStatusCode());

            ChangeStreamDocument<Document> change = null;
            for (int i = 0; i < 15 && change == null; i++) {
                change = cursor.tryNext();
                if (change == null) {
                    Thread.sleep(100);
                }
            }
            assertNotNull(change, "Replica Set Change Stream must emit insert event");
            assertEquals("evt_cdc_probe_001", change.getFullDocument().getString("event_id"));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            fail("Interrupted waiting for Change Stream event");
        }
    }

    @Test
    void persistsAllSevenEventsWithDecimal128NoExpiresAtAndSanitizedContext() {
        String ts = Instant.now().minusSeconds(10).toString();
        String[] payloads = {
                """
                {"event_id":"evt_it_000001","schema_version":"1.0","event_type":"product_view","source":"web_client",
                 "user_id":"u_it_1","session_id":"s_it_1","event_timestamp":"%s",
                 "payload":{"product_id":"laptop_001","category":"Laptop","price":18500000.75},
                 "context":{"page_path":"/products/laptop_001?auth=secret_token"}}""".formatted(ts),
                """
                {"event_id":"evt_it_000002","schema_version":"1.0","event_type":"search_query","source":"web_client",
                 "user_id":"u_it_1","session_id":"s_it_1","event_timestamp":"%s",
                 "payload":{"keyword":"gaming laptop","result_count":15}}""".formatted(ts),
                """
                {"event_id":"evt_it_000003","schema_version":"1.0","event_type":"filter_applied","source":"web_client",
                 "user_id":"u_it_1","session_id":"s_it_1","event_timestamp":"%s",
                 "payload":{"filters":{"brand":["Acer"],"price_max":25000000}}}""".formatted(ts),
                """
                {"event_id":"evt_it_000004","schema_version":"1.0","event_type":"add_to_cart","source":"web_client",
                 "user_id":"u_it_1","session_id":"s_it_1","event_timestamp":"%s",
                 "payload":{"product_id":"laptop_001","quantity":2,"unit_price":18500000.75}}""".formatted(ts),
                """
                {"event_id":"evt_it_000005","schema_version":"1.0","event_type":"remove_from_cart","source":"web_client",
                 "user_id":"u_it_1","session_id":"s_it_1","event_timestamp":"%s",
                 "payload":{"product_id":"laptop_001","quantity":1}}""".formatted(ts),
                """
                {"event_id":"evt_it_000006","schema_version":"1.0","event_type":"checkout_started","source":"web_client",
                 "user_id":"u_it_1","session_id":"s_it_1","event_timestamp":"%s",
                 "payload":{"cart_value":18500000.75,"item_count":1,"items":[{"product_id":"laptop_001","quantity":1,"unit_price":18500000.75}]}}""".formatted(ts),
                """
                {"event_id":"evt_it_000007","schema_version":"1.0","event_type":"checkout_completed","source":"web_client",
                 "user_id":"u_it_1","session_id":"s_it_1","event_timestamp":"%s",
                 "payload":{"order_id":"ord_it_1","total_amount":18500000.75,"item_count":1,"items":[{"product_id":"laptop_001","quantity":1,"unit_price":18500000.75}]}}""".formatted(ts)
        };

        for (String json : payloads) {
            ResponseEntity<SingleIngestionResponse> resp = postJson("/api/v1/events", json, SingleIngestionResponse.class);
            assertEquals(HttpStatus.ACCEPTED, resp.getStatusCode());
            assertEquals(SingleStatus.ACCEPTED, resp.getBody().status());
        }

        assertEquals(7L, mongoTemplate.getCollection("events").countDocuments());

        Document viewDoc = mongoTemplate.getCollection("events").find(new Document("event_id", "evt_it_000001")).first();
        assertNotNull(viewDoc);
        assertFalse(viewDoc.containsKey("expires_at"), "expires_at must NOT be set at ingestion");
        assertFalse(viewDoc.containsKey("_class"), "_class must NOT be written");
        Document payload = viewDoc.get("payload", Document.class);
        assertInstanceOf(Decimal128.class, payload.get("price"));
        assertEquals(new BigDecimal("18500000.75"), payload.get("price", Decimal128.class).bigDecimalValue());
        assertEquals("/products/laptop_001", viewDoc.get("context", Document.class).getString("page_path"));
    }

    @Test
    void handlesTenConcurrentThreadsSendingIdenticalEventId() throws Exception {
        String ts = Instant.now().minusSeconds(5).toString();
        String json = """
                {
                  "event_id": "evt_concurrent_999",
                  "schema_version": "1.0",
                  "event_type": "product_view",
                  "source": "web_client",
                  "user_id": "u_conc",
                  "session_id": "s_conc",
                  "event_timestamp": "%s",
                  "payload": { "product_id": "phone_002", "category": "Phone", "price": 999.99 }
                }
                """.formatted(ts);

        int threads = 10;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        List<Future<ResponseEntity<SingleIngestionResponse>>> futures = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                start.await();
                return postJson("/api/v1/events", json, SingleIngestionResponse.class);
            }));
        }
        ready.await();
        start.countDown();

        int acceptedCount = 0;
        int duplicateCount = 0;
        for (Future<ResponseEntity<SingleIngestionResponse>> future : futures) {
            ResponseEntity<SingleIngestionResponse> resp = future.get();
            if (resp.getStatusCode() == HttpStatus.ACCEPTED) {
                acceptedCount++;
            } else if (resp.getStatusCode() == HttpStatus.OK
                    && resp.getBody().status() == SingleStatus.DUPLICATE_IGNORED) {
                duplicateCount++;
            } else {
                fail("Unexpected status: " + resp.getStatusCode());
            }
        }
        pool.shutdown();

        assertEquals(1, acceptedCount);
        assertEquals(9, duplicateCount);
        assertEquals(1L, mongoTemplate.getCollection("events")
                .countDocuments(new Document("event_id", "evt_concurrent_999")));
    }

    @Test
    void enforcesDatabaseJsonSchemaAgainstDirectDoubleInsert() {
        Document invalidDoublePriceDoc = new Document()
                .append("event_id", "evt_direct_bad_1")
                .append("schema_version", "1.0")
                .append("event_type", "product_view")
                .append("source", "web_client")
                .append("user_id", "u1")
                .append("session_id", "s1")
                .append("event_timestamp", new Date())
                .append("ingested_at", new Date())
                .append("payload", new Document("product_id", "p1").append("category", "Laptop").append("price", 150.5));

        assertThrows(MongoWriteException.class,
                () -> mongoTemplate.getCollection("events").insertOne(invalidDoublePriceDoc));
    }

    @Test
    void rejectsOversizedJsonWith413ForBothContentLengthAndChunked() throws Exception {
        String padding = "a".repeat(2_200_000);
        String oversizedJson = """
                {
                  "event_id": "evt_oversized_01",
                  "schema_version": "1.0",
                  "event_type": "search_query",
                  "source": "web_client",
                  "user_id": "u_big",
                  "session_id": "s_big",
                  "event_timestamp": "%s",
                  "payload": { "keyword": "%s", "result_count": 0 }
                }
                """.formatted(Instant.now().toString(), padding);
        byte[] bytes = oversizedJson.getBytes(StandardCharsets.UTF_8);

        HttpClient client = HttpClient.newHttpClient();
        URI uri = URI.create("http://127.0.0.1:" + port + "/api/v1/events");

        // 1. Explicit Content-Length > 2 MiB
        HttpRequest fixedReq = HttpRequest.newBuilder(uri)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(bytes))
                .build();
        HttpResponse<String> fixedResp = client.send(fixedReq, HttpResponse.BodyHandlers.ofString());
        assertEquals(413, fixedResp.statusCode());
        assertTrue(fixedResp.body().contains("PAYLOAD_TOO_LARGE"));

        // 2. Chunked stream (no Content-Length) > 2 MiB
        HttpRequest chunkedReq = HttpRequest.newBuilder(uri)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofInputStream(() -> new ByteArrayInputStream(bytes)))
                .build();
        HttpResponse<String> chunkedResp = client.send(chunkedReq, HttpResponse.BodyHandlers.ofString());
        assertEquals(413, chunkedResp.statusCode());
        assertTrue(chunkedResp.body().contains("PAYLOAD_TOO_LARGE"));
    }

    @Test
    void processesMixedBatchAndRejectsInvalidClientEvents() {
        String ts = Instant.now().minusSeconds(10).toString();
        String seed = """
                {"event_id":"evt_batch_seed_1","schema_version":"1.0","event_type":"product_view","source":"web_client",
                 "user_id":"u1","session_id":"s1","event_timestamp":"%s",
                 "payload":{"product_id":"p1","category":"Laptop","price":100.00}}""".formatted(ts);
        assertEquals(HttpStatus.ACCEPTED, postJson("/api/v1/events", seed, SingleIngestionResponse.class).getStatusCode());

        String batch = """
                {
                  "events": [
                    {"event_id":"evt_batch_new_1","schema_version":"1.0","event_type":"product_view","source":"web_client",
                     "user_id":"u1","session_id":"s1","event_timestamp":"%s",
                     "payload":{"product_id":"p2","category":"Laptop","price":250.00}},
                    {"event_id":"evt_batch_seed_1","schema_version":"1.0","event_type":"product_view","source":"web_client",
                     "user_id":"u1","session_id":"s1","event_timestamp":"%s",
                     "payload":{"product_id":"p1","category":"Laptop","price":100.00}},
                    {"event_id":"evt_batch_bad_1","schema_version":"1.0","event_type":"cart_abandon","source":"web_client",
                     "user_id":"u1","session_id":"s1","event_timestamp":"%s",
                     "payload":{"item_count":1}}
                  ]
                }
                """.formatted(ts, ts, ts);

        ResponseEntity<BatchIngestionResponse> resp = postJson("/api/v1/events/batch", batch, BatchIngestionResponse.class);
        assertEquals(HttpStatus.ACCEPTED, resp.getStatusCode());
        assertNotNull(resp.getBody());
        assertEquals(3, resp.getBody().totalReceived());
        assertEquals(1, resp.getBody().acceptedCount());
        assertEquals(1, resp.getBody().duplicateCount());
        assertEquals(1, resp.getBody().rejectedCount());
        assertEquals(0, resp.getBody().retryableErrorCount());
        assertEquals(BatchItemStatus.ACCEPTED, resp.getBody().results().get(0).status());
        assertEquals(BatchItemStatus.DUPLICATE_IGNORED, resp.getBody().results().get(1).status());
        assertEquals(BatchItemStatus.REJECTED, resp.getBody().results().get(2).status());

        String futureJson = """
                {"event_id":"evt_future_bad_1","schema_version":"1.0","event_type":"product_view","source":"web_client",
                 "user_id":"u1","session_id":"s1","event_timestamp":"%s",
                 "payload":{"product_id":"p1","category":"Laptop","price":100.00}}"""
                .formatted(Instant.now().plus(10, ChronoUnit.MINUTES).toString());
        ResponseEntity<ApiErrorResponse> futureResp = postJson("/api/v1/events", futureJson, ApiErrorResponse.class);
        assertEquals(HttpStatus.BAD_REQUEST, futureResp.getStatusCode());
        assertEquals("INVALID_TIMESTAMP_FUTURE", futureResp.getBody().errorCode());

        // Decimal128 overflow must return 400 VALIDATION_ERROR (never 500)
        String overflowJson = """
                {"event_id":"evt_overflow_bad_1","schema_version":"1.0","event_type":"product_view","source":"web_client",
                 "user_id":"u1","session_id":"s1","event_timestamp":"%s",
                 "payload":{"product_id":"p1","category":"Laptop","price":1e7000}}""".formatted(ts);
        ResponseEntity<ApiErrorResponse> overflowResp = postJson("/api/v1/events", overflowJson, ApiErrorResponse.class);
        assertEquals(HttpStatus.BAD_REQUEST, overflowResp.getStatusCode());
        assertEquals("VALIDATION_ERROR", overflowResp.getBody().errorCode());

        // Malformed JSON -> 400 MALFORMED_JSON
        ResponseEntity<ApiErrorResponse> malformedResp = postJson("/api/v1/events", "{invalid-json", ApiErrorResponse.class);
        assertEquals(HttpStatus.BAD_REQUEST, malformedResp.getStatusCode());
        assertEquals("MALFORMED_JSON", malformedResp.getBody().errorCode());

        // Empty batch (0 items) & oversized batch (501 items) -> 400 VALIDATION_ERROR
        ResponseEntity<ApiErrorResponse> emptyBatchResp = postJson("/api/v1/events/batch", "{\"events\":[]}", ApiErrorResponse.class);
        assertEquals(HttpStatus.BAD_REQUEST, emptyBatchResp.getStatusCode());
        assertEquals("VALIDATION_ERROR", emptyBatchResp.getBody().errorCode());

        String itemTemplate = """
                {"event_id":"evt_b501_%03d","schema_version":"1.0","event_type":"search_query","source":"web_client",
                 "user_id":"u1","session_id":"s1","event_timestamp":"%s","payload":{"keyword":"k","result_count":1}}""";
        StringBuilder sb = new StringBuilder("{\"events\":[");
        for (int i = 0; i < 501; i++) {
            if (i > 0) sb.append(',');
            sb.append(itemTemplate.formatted(i, ts));
        }
        sb.append("]}");
        ResponseEntity<ApiErrorResponse> overBatchResp = postJson("/api/v1/events/batch", sb.toString(), ApiErrorResponse.class);
        assertEquals(HttpStatus.BAD_REQUEST, overBatchResp.getStatusCode());
        assertEquals("VALIDATION_ERROR", overBatchResp.getBody().errorCode());
    }

    @Test
    void unorderedBulkKeepsFirstInBatchAndDistinguishesOtherUniqueConflicts() {
        var collection = mongoTemplate.getCollection("events");
        collection.createIndex(new Document("session_id", 1),
                new com.mongodb.client.model.IndexOptions().unique(true).name("only_one_per_session"));
        try {
            String event = """
                    {"event_id":"%s","schema_version":"1.0","event_type":"product_view","source":"web_client",
                     "user_id":"u1","session_id":"%s","event_timestamp":"%s",
                     "payload":{"product_id":"%s","category":"Laptop","price":100.00}}""";
            String now = Instant.now().minusSeconds(5).toString();
            String first = event.formatted("evt_phase7_first", "s1", now, "first");
            String duplicate = event.formatted("evt_phase7_first", "s2", now, "duplicate");
            String seed = event.formatted("evt_phase7_seed", "s3", now, "seed");
            String rejected = event.formatted("evt_phase7_failed", "s3", now, "conflict");
            String repeatRejected = event.formatted("evt_phase7_failed", "s4", now, "conflict");
            String last = event.formatted("evt_phase7_last", "s5", now, "last");
            assertEquals(HttpStatus.ACCEPTED, postJson("/api/v1/events", seed, SingleIngestionResponse.class).getStatusCode());
            String batch = "{\"events\":[" + String.join(",", first, duplicate, seed, rejected, repeatRejected, last) + "]}";
            var response = postJson("/api/v1/events/batch", batch, BatchIngestionResponse.class);
            assertEquals(HttpStatus.ACCEPTED, response.getStatusCode());
            assertEquals(java.util.List.of(BatchItemStatus.ACCEPTED, BatchItemStatus.DUPLICATE_IGNORED,
                    BatchItemStatus.DUPLICATE_IGNORED, BatchItemStatus.REJECTED, BatchItemStatus.REJECTED,
                    BatchItemStatus.ACCEPTED), response.getBody().results().stream().map(item -> item.status()).toList());
            Document stored = collection.find(new Document("event_id", "evt_phase7_first")).first();
            assertNotNull(stored);
            assertEquals("first", stored.get("payload", Document.class).getString("product_id"));
            assertEquals(3, collection.countDocuments());
        } finally {
            collection.dropIndex("only_one_per_session");
        }
    }

    private <T> ResponseEntity<T> postJson(String path, String json, Class<T> type) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        return restTemplate.postForEntity(path, new HttpEntity<>(json, headers), type);
    }
}
