package com.clickstream.api.integration;

import com.clickstream.api.dto.IngestionResponses.ApiErrorResponse;
import com.clickstream.api.dto.IngestionResponses.SingleIngestionResponse;
import java.time.Instant;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "app.security.api-key-enabled=true",
                "app.security.api-key=test-secret-key-123"
        }
)
class ApiKeySecurityIntegrationTest {

    private static final String TEST_DB_NAME = "clickstream_auth_it_db";
    private static String effectiveMongoUri;

    @Autowired
    private TestRestTemplate restTemplate;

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
    void enforcesApiKeyWhenEnabled() {
        String body = """
                {"event_id":"evt_auth_test_1","schema_version":"1.0","event_type":"product_view","source":"web_client",
                 "user_id":"u1","session_id":"s1","event_timestamp":"%s",
                 "payload":{"product_id":"p1","category":"Laptop","price":100.00}}"""
                .formatted(Instant.now().minusSeconds(5).toString());

        HttpHeaders noKeyHeaders = new HttpHeaders();
        noKeyHeaders.setContentType(MediaType.APPLICATION_JSON);
        ResponseEntity<ApiErrorResponse> unauthResp = restTemplate.postForEntity(
                "/api/v1/events", new HttpEntity<>(body, noKeyHeaders), ApiErrorResponse.class);
        assertEquals(HttpStatus.UNAUTHORIZED, unauthResp.getStatusCode());
        assertEquals("UNAUTHORIZED", unauthResp.getBody().errorCode());

        HttpHeaders validHeaders = new HttpHeaders();
        validHeaders.setContentType(MediaType.APPLICATION_JSON);
        validHeaders.set("X-API-Key", "test-secret-key-123");
        ResponseEntity<SingleIngestionResponse> okResp = restTemplate.postForEntity(
                "/api/v1/events", new HttpEntity<>(body, validHeaders), SingleIngestionResponse.class);
        assertEquals(HttpStatus.ACCEPTED, okResp.getStatusCode());
    }
}
