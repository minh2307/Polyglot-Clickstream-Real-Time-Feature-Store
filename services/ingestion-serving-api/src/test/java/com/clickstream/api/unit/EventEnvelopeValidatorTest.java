package com.clickstream.api.unit;

import com.clickstream.api.config.AppProperties;
import com.clickstream.api.dto.EventEnvelopeRequest;
import com.clickstream.api.exception.EventValidationException;
import com.clickstream.api.model.EventDocument;
import com.clickstream.api.validation.*;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class EventEnvelopeValidatorTest {

    private ObjectMapper objectMapper;
    private EventEnvelopeValidator validator;
    private Instant fixedNow;

    @BeforeEach
    void setUp() {
        fixedNow = Instant.parse("2026-12-01T10:00:00Z");
        Clock fixedClock = Clock.fixed(fixedNow, ZoneOffset.UTC);

        objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);

        Validator beanValidator = Validation.buildDefaultValidatorFactory().getValidator();
        AppProperties props = new AppProperties();

        List<EventPayloadValidator> payloadValidators = List.of(
                new ProductViewPayloadValidator(),
                new SearchQueryPayloadValidator(),
                new FilterAppliedPayloadValidator(objectMapper),
                new AddToCartPayloadValidator(),
                new RemoveFromCartPayloadValidator(),
                new CheckoutStartedPayloadValidator(),
                new CheckoutCompletedPayloadValidator()
        );
        validator = new EventEnvelopeValidator(beanValidator, payloadValidators, props, fixedClock);
    }

    @Test
    void acceptsAllSevenClientEventTypesWithDecimal128AndStripsQueryParams() throws Exception {
        String[] eventsJson = {
                """
                {
                  "event_id": "evt_test_0001",
                  "schema_version": "1.0",
                  "event_type": "product_view",
                  "source": "web_client",
                  "user_id": "user_1",
                  "session_id": "sess_1",
                  "event_timestamp": "2026-12-01T09:59:55Z",
                  "payload": { "product_id": "laptop_001", "category": "Laptop", "price": 18500000.55, "brand": "Acer" },
                  "context": { "page_path": "/products/laptop_001?token=secret123#top" }
                }
                """,
                """
                {
                  "event_id": "evt_test_0002",
                  "schema_version": "1.1",
                  "event_type": "search_query",
                  "source": "mobile_client",
                  "user_id": "user_1",
                  "session_id": "sess_1",
                  "event_timestamp": "2026-12-01T09:59:56Z",
                  "payload": { "keyword": "gaming laptop", "result_count": 12 }
                }
                """,
                """
                {
                  "event_id": "evt_test_0003",
                  "schema_version": "1.0",
                  "event_type": "filter_applied",
                  "source": "simulator",
                  "user_id": "user_1",
                  "session_id": "sess_1",
                  "event_timestamp": "2026-12-01T09:59:57Z",
                  "payload": { "filters": { "brand": ["Acer"], "price_max": 25000000 }, "category": "Laptop" }
                }
                """,
                """
                {
                  "event_id": "evt_test_0004",
                  "schema_version": "1.0",
                  "event_type": "add_to_cart",
                  "source": "web_client",
                  "user_id": "user_1",
                  "session_id": "sess_1",
                  "event_timestamp": "2026-12-01T09:59:58Z",
                  "payload": { "product_id": "laptop_001", "quantity": 2, "unit_price": 18500000.00 }
                }
                """,
                """
                {
                  "event_id": "evt_test_0005",
                  "schema_version": "1.0",
                  "event_type": "remove_from_cart",
                  "source": "web_client",
                  "user_id": "user_1",
                  "session_id": "sess_1",
                  "event_timestamp": "2026-12-01T09:59:59Z",
                  "payload": { "product_id": "laptop_001", "quantity": 1 }
                }
                """,
                """
                {
                  "event_id": "evt_test_0006",
                  "schema_version": "1.0",
                  "event_type": "checkout_started",
                  "source": "web_client",
                  "user_id": "user_1",
                  "session_id": "sess_1",
                  "event_timestamp": "2026-12-01T10:00:00Z",
                  "payload": {
                    "cart_value": 18500000.00,
                    "item_count": 1,
                    "items": [{ "product_id": "laptop_001", "quantity": 1, "unit_price": 18500000.00 }]
                  }
                }
                """,
                """
                {
                  "event_id": "evt_test_0007",
                  "schema_version": "1.0",
                  "event_type": "checkout_completed",
                  "source": "web_client",
                  "user_id": "user_1",
                  "session_id": "sess_1",
                  "event_timestamp": "2026-12-01T10:00:00Z",
                  "payload": {
                    "order_id": "ord_001",
                    "total_amount": 18500000.00,
                    "item_count": 1,
                    "items": [{ "product_id": "laptop_001", "quantity": 1, "unit_price": 18500000.00 }]
                  }
                }
                """
        };

        for (int i = 0; i < eventsJson.length; i++) {
            EventEnvelopeRequest req = objectMapper.readValue(eventsJson[i], EventEnvelopeRequest.class);
            EventDocument doc = validator.validateAndBuildDocument(req);
            assertEquals(fixedNow, doc.getIngestedAt());
            assertNotNull(doc.getPayload());
            if (i == 0) {
                assertInstanceOf(Decimal128.class, doc.getPayload().get("price"));
                assertEquals(new BigDecimal("18500000.55"),
                        ((Decimal128) doc.getPayload().get("price")).bigDecimalValue());
                assertEquals("/products/laptop_001", doc.getContext().getString("page_path"));
            }
            if (i == 5) {
                @SuppressWarnings("unchecked")
                List<Document> items = (List<Document>) doc.getPayload().get("items");
                assertInstanceOf(Decimal128.class, items.get(0).get("unit_price"));
            }
        }
    }

    @Test
    void rejectsClientCartAbandonAndSystemSource() throws Exception {
        String json = """
                {
                  "event_id": "evt_test_abandon_1",
                  "schema_version": "1.0",
                  "event_type": "cart_abandon",
                  "source": "web_client",
                  "user_id": "user_1",
                  "session_id": "sess_1",
                  "event_timestamp": "2026-12-01T10:00:00Z",
                  "payload": { "item_count": 1 }
                }
                """;
        EventEnvelopeRequest req = objectMapper.readValue(json, EventEnvelopeRequest.class);
        EventValidationException ex = assertThrows(EventValidationException.class,
                () -> validator.validateAndBuildDocument(req));
        assertEquals("INVALID_EVENT_SOURCE", ex.getErrorCode());

        String systemSourceJson = """
                {
                  "event_id": "evt_test_sys_src_1",
                  "schema_version": "1.0",
                  "event_type": "product_view",
                  "source": "system_inferrer",
                  "user_id": "user_1",
                  "session_id": "sess_1",
                  "event_timestamp": "2026-12-01T10:00:00Z",
                  "payload": { "product_id": "p1", "category": "Laptop", "price": 100.00 }
                }
                """;
        EventEnvelopeRequest sysReq = objectMapper.readValue(systemSourceJson, EventEnvelopeRequest.class);
        assertEquals("INVALID_EVENT_SOURCE",
                assertThrows(EventValidationException.class,
                        () -> validator.validateAndBuildDocument(sysReq)).getErrorCode());
    }

    @Test
    void rejectsDecimal128OverflowAndOmitsEmptySanitizedPagePath() throws Exception {
        String hugeExponentJson = """
                {
                  "event_id": "evt_test_huge_exp",
                  "schema_version": "1.0",
                  "event_type": "product_view",
                  "source": "web_client",
                  "user_id": "user_1",
                  "session_id": "sess_1",
                  "event_timestamp": "2026-12-01T10:00:00Z",
                  "payload": { "product_id": "p1", "category": "Laptop", "price": 1e7000 }
                }
                """;
        EventEnvelopeRequest hugeReq = objectMapper.readValue(hugeExponentJson, EventEnvelopeRequest.class);
        EventValidationException ex = assertThrows(EventValidationException.class,
                () -> validator.validateAndBuildDocument(hugeReq));
        assertEquals("VALIDATION_ERROR", ex.getErrorCode());

        String queryOnlyPath = """
                {
                  "event_id": "evt_test_qpath_1",
                  "schema_version": "1.0",
                  "event_type": "search_query",
                  "source": "web_client",
                  "user_id": "user_1",
                  "session_id": "sess_1",
                  "event_timestamp": "2026-12-01T10:00:00Z",
                  "payload": { "keyword": "laptop", "result_count": 3 },
                  "context": { "page_path": "?token=secret_only" }
                }
                """;
        EventEnvelopeRequest qpReq = objectMapper.readValue(queryOnlyPath, EventEnvelopeRequest.class);
        EventDocument doc = validator.validateAndBuildDocument(qpReq);
        assertNull(doc.getContext());
    }

    @Test
    void rejectsFutureTimestampBeyondFiveMinutes() throws Exception {
        String json = """
                {
                  "event_id": "evt_test_future_1",
                  "schema_version": "1.0",
                  "event_type": "product_view",
                  "source": "web_client",
                  "user_id": "user_1",
                  "session_id": "sess_1",
                  "event_timestamp": "2026-12-01T10:05:01Z",
                  "payload": { "product_id": "p1", "category": "Laptop", "price": 100.00 }
                }
                """;
        EventEnvelopeRequest req = objectMapper.readValue(json, EventEnvelopeRequest.class);
        EventValidationException ex = assertThrows(EventValidationException.class,
                () -> validator.validateAndBuildDocument(req));
        assertEquals("INVALID_TIMESTAMP_FUTURE", ex.getErrorCode());
    }

    @Test
    void rejectsNegativeMoneyAndSubCentScale() throws Exception {
        String negJson = """
                {
                  "event_id": "evt_test_neg_1",
                  "schema_version": "1.0",
                  "event_type": "product_view",
                  "source": "web_client",
                  "user_id": "user_1",
                  "session_id": "sess_1",
                  "event_timestamp": "2026-12-01T10:00:00Z",
                  "payload": { "product_id": "p1", "category": "Laptop", "price": -1.00 }
                }
                """;
        EventEnvelopeRequest negReq = objectMapper.readValue(negJson, EventEnvelopeRequest.class);
        assertEquals("VALIDATION_ERROR",
                assertThrows(EventValidationException.class,
                        () -> validator.validateAndBuildDocument(negReq)).getErrorCode());

        String scaleJson = """
                {
                  "event_id": "evt_test_scale_1",
                  "schema_version": "1.0",
                  "event_type": "product_view",
                  "source": "web_client",
                  "user_id": "user_1",
                  "session_id": "sess_1",
                  "event_timestamp": "2026-12-01T10:00:00Z",
                  "payload": { "product_id": "p1", "category": "Laptop", "price": 10.123 }
                }
                """;
        EventEnvelopeRequest scaleReq = objectMapper.readValue(scaleJson, EventEnvelopeRequest.class);
        assertEquals("VALIDATION_ERROR",
                assertThrows(EventValidationException.class,
                        () -> validator.validateAndBuildDocument(scaleReq)).getErrorCode());
    }

    @Test
    void rejectsUnsupportedMajorSchemaVersionAndBadEventId() throws Exception {
        String badVersion = """
                {
                  "event_id": "evt_test_ver_1",
                  "schema_version": "2.0",
                  "event_type": "product_view",
                  "source": "web_client",
                  "user_id": "user_1",
                  "session_id": "sess_1",
                  "event_timestamp": "2026-12-01T10:00:00Z",
                  "payload": { "product_id": "p1", "category": "Laptop", "price": 10.00 }
                }
                """;
        EventEnvelopeRequest verReq = objectMapper.readValue(badVersion, EventEnvelopeRequest.class);
        assertEquals("UNSUPPORTED_SCHEMA_VERSION",
                assertThrows(EventValidationException.class,
                        () -> validator.validateAndBuildDocument(verReq)).getErrorCode());

        String badId = """
                {
                  "event_id": "bad_id",
                  "schema_version": "1.0",
                  "event_type": "product_view",
                  "source": "web_client",
                  "user_id": "user_1",
                  "session_id": "sess_1",
                  "event_timestamp": "2026-12-01T10:00:00Z",
                  "payload": { "product_id": "p1", "category": "Laptop", "price": 10.00 }
                }
                """;
        EventEnvelopeRequest idReq = objectMapper.readValue(badId, EventEnvelopeRequest.class);
        assertEquals("VALIDATION_ERROR",
                assertThrows(EventValidationException.class,
                        () -> validator.validateAndBuildDocument(idReq)).getErrorCode());
    }
}
