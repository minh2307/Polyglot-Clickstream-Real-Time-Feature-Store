package com.clickstream.api.integration;

import com.clickstream.api.dto.FeatureResponses.ProductFeaturesResponse;
import com.clickstream.api.dto.FeatureResponses.RecentViewsResponse;
import com.clickstream.api.dto.FeatureResponses.SessionStateResponse;
import com.clickstream.api.dto.FeatureResponses.TrendingProductsResponse;
import com.clickstream.api.dto.FeatureResponses.UserFeaturesResponse;
import com.clickstream.api.dto.IngestionResponses.ApiErrorResponse;
import com.clickstream.api.model.EventDocument;
import com.clickstream.api.service.CartAbandonWorker;
import com.mongodb.MongoTimeoutException;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.reset;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "app.redis.key-prefix=p3java:",
                "app.abandon.worker-enabled=false",
                "app.abandon.lease-duration-ms=60000",
                "app.streaming.exact-enabled=true"
        }
)
class Phase3RedisServingIntegrationTest {

    private static final String TEST_DB_NAME = "clickstream_p3_java_it";
    private static final String PREFIX = "p3java:";
    private static String effectiveMongoUri;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @MockitoSpyBean
    private MongoTemplate mongoTemplate;

    @Autowired
    private CartAbandonWorker abandonWorker;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        if (effectiveMongoUri == null) {
            effectiveMongoUri = TestMongoSchemaSupport.resolveAndInit(TEST_DB_NAME);
        }
        registry.add("spring.data.mongodb.uri", () -> effectiveMongoUri);
        String redisHost = System.getenv().getOrDefault("REDIS_HOST", "redis");
        String redisPort = System.getenv().getOrDefault("REDIS_PORT", "6379");
        registry.add("spring.data.redis.host", () -> redisHost);
        registry.add("spring.data.redis.port", () -> redisPort);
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

    @BeforeEach
    void resetState() {
        Set<String> keys = redisTemplate.keys(PREFIX + "*");
        if (keys != null && !keys.isEmpty()) {
            redisTemplate.delete(keys);
        }
        mongoTemplate.getCollection("events").deleteMany(new Document());
    }

    @Test
    void readsFinalizedExactWindowFromRealRedisWithoutChangingV1() {
        long cutoff = 1770000000000L;
        String exactPrefix = PREFIX + "streaming:v2:";
        String route = "/api/v1/trending/products";
        ResponseEntity<ApiErrorResponse> unavailable = restTemplate.getForEntity(
                route + "?precision=exact", ApiErrorResponse.class);
        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, unavailable.getStatusCode());
        redisTemplate.opsForValue().set(exactPrefix + "ready", cutoff + ":0", Duration.ofSeconds(15));
        redisTemplate.opsForZSet().add(exactPrefix + "events", "[\"lower\",[\"alpha\"],5]", cutoff - 3_600_000L);
        redisTemplate.opsForZSet().add(exactPrefix + "events", "[\"pre\",[\"excluded\"],5]", cutoff - 3_600_001L);
        redisTemplate.opsForZSet().add(exactPrefix + "events", "[\"upper\",[\"beta\"],5]", cutoff);
        redisTemplate.opsForZSet().add(exactPrefix + "events", "[\"post\",[\"excluded\"],5]", cutoff + 1);
        ResponseEntity<TrendingProductsResponse> exact = restTemplate.getForEntity(
                route + "?precision=exact", TrendingProductsResponse.class);
        assertEquals(HttpStatus.OK, exact.getStatusCode());
        assertNotNull(exact.getBody());
        assertEquals("event_time_exact_3600s", exact.getBody().granularity());
        assertEquals(Instant.ofEpochMilli(cutoff), exact.getBody().asOf());
        assertEquals(List.of("alpha", "beta"), exact.getBody().items().stream().map(item -> item.productId()).toList());
        ResponseEntity<TrendingProductsResponse> approximate = restTemplate.getForEntity(
                route, TrendingProductsResponse.class);
        assertNotNull(approximate.getBody());
        assertEquals("5m_bucket_13_approx", approximate.getBody().granularity());
        assertTrue(approximate.getBody().items().isEmpty());
    }

    @Test
    void servesAllFiveOnlineFeatureEndpointsIncluding13BucketTrending() {
        long nowSec = Instant.now().getEpochSecond();
        long nowMs = nowSec * 1000L;
        long curBucket = (nowSec / 300L) * 300L;
        long oldest13thBucket = curBucket - (12L * 300L);

        // Seed 13-bucket trending (including 13th bucket near 60m boundary)
        redisTemplate.opsForZSet().incrementScore(PREFIX + "trending:products:5m:" + oldest13thBucket, "laptop_001", 5.0);
        redisTemplate.opsForZSet().incrementScore(PREFIX + "trending:products:5m:" + curBucket, "laptop_001", 4.0);
        redisTemplate.opsForZSet().incrementScore(PREFIX + "trending:products:5m:" + curBucket, "phone_002", 6.0);

        // Seed recent views
        redisTemplate.opsForList().leftPushAll(PREFIX + "user:u_p3:recent_views", "phone_002", "laptop_001");

        // Seed per-entity sliding windows (1 expired > 1h ago, 2 inside 1h)
        redisTemplate.opsForZSet().add(PREFIX + "feature:user:u_p3:views", "evt_old", (double) (nowMs - 3_700_000L));
        redisTemplate.opsForZSet().add(PREFIX + "feature:user:u_p3:views", "evt_v1", (double) (nowMs - 60_000L));
        redisTemplate.opsForZSet().add(PREFIX + "feature:user:u_p3:views", "evt_v2", (double) (nowMs - 10_000L));
        redisTemplate.opsForZSet().add(PREFIX + "feature:user:u_p3:searches", "evt_s1", (double) (nowMs - 5_000L));
        redisTemplate.opsForZSet().add(PREFIX + "feature:user:u_p3:cart_adds", "evt_ca1", (double) (nowMs - 40_000_000L));

        redisTemplate.opsForZSet().add(PREFIX + "feature:product:laptop_001:views", "evt_v1", (double) (nowMs - 60_000L));
        redisTemplate.opsForZSet().add(PREFIX + "feature:product:laptop_001:views", "evt_v2", (double) (nowMs - 10_000L));
        redisTemplate.opsForZSet().add(PREFIX + "feature:product:laptop_001:cart_adds", "evt_ca1", (double) (nowMs - 5_000L));

        // Seed session & cart
        redisTemplate.opsForHash().putAll(PREFIX + "session:sess_p3", Map.of(
                "user_id", "u_p3",
                "first_event_ts_ms", String.valueOf(nowMs - 120_000L),
                "last_event_ts_ms", String.valueOf(nowMs),
                "last_event_type", "add_to_cart",
                "event_count", "4"
        ));
        redisTemplate.opsForSet().add(PREFIX + "session:sess_p3:viewed_products", "laptop_001", "phone_002");
        redisTemplate.opsForHash().putAll(PREFIX + "cart:active:sess_p3", Map.of("status", "ACTIVE", "cart_cycle", "2"));

        // 1. Trending (13 buckets -> laptop_001 = 5+4 = 9.0, phone_002 = 6.0)
        ResponseEntity<TrendingProductsResponse> trending = restTemplate.getForEntity(
                "/api/v1/trending/products?window=1h&limit=10", TrendingProductsResponse.class);
        assertEquals(HttpStatus.OK, trending.getStatusCode());
        assertEquals("5m_bucket_13_approx", trending.getBody().granularity());
        assertEquals("laptop_001", trending.getBody().items().get(0).productId());
        assertEquals(9.0, trending.getBody().items().get(0).score());

        // 2. Recent views
        ResponseEntity<RecentViewsResponse> recent = restTemplate.getForEntity(
                "/api/v1/users/u_p3/recent-views?limit=5", RecentViewsResponse.class);
        assertEquals(HttpStatus.OK, recent.getStatusCode());
        assertEquals(2, recent.getBody().productIds().size());

        // Explicit as_of includes the exact lower boundary and leaves older data available.
        String viewsKey = PREFIX + "feature:user:u_p3:views";
        redisTemplate.opsForZSet().add(viewsKey, "evt_boundary", (double) (nowMs - 3_600_000L));
        var atBoundary = restTemplate.getForEntity("/api/v1/features/users/u_p3?as_of=" + Instant.ofEpochMilli(nowMs),
                UserFeaturesResponse.class);
        assertEquals(HttpStatus.OK, atBoundary.getStatusCode());
        assertEquals(3L, atBoundary.getBody().features().totalViews1h());
        assertNotNull(redisTemplate.opsForZSet().score(viewsKey, "evt_old"));
        redisTemplate.opsForZSet().remove(viewsKey, "evt_boundary");

        // 3. User features (expired evt_old pruned -> total_views_1h == 2)
        ResponseEntity<UserFeaturesResponse> uFeat = restTemplate.getForEntity(
                "/api/v1/features/users/u_p3", UserFeaturesResponse.class);
        assertEquals(HttpStatus.OK, uFeat.getStatusCode());
        assertEquals(2L, uFeat.getBody().features().totalViews1h());
        assertEquals(1L, uFeat.getBody().features().searchCount1h());
        assertEquals(1L, uFeat.getBody().features().cartAddCount24h());
        assertNull(redisTemplate.opsForZSet().score(viewsKey, "evt_old"));

        // 4. Product features (1/2 = 0.5)
        ResponseEntity<ProductFeaturesResponse> pFeat = restTemplate.getForEntity(
                "/api/v1/features/products/laptop_001", ProductFeaturesResponse.class);
        assertEquals(HttpStatus.OK, pFeat.getStatusCode());
        assertEquals(2L, pFeat.getBody().features().viewCount1h());
        assertEquals(1L, pFeat.getBody().features().cartCount1h());
        assertEquals(0.5, pFeat.getBody().features().viewToCartRate1h());

        // 5. Session state + 404 on missing session
        ResponseEntity<SessionStateResponse> sessResp = restTemplate.getForEntity(
                "/api/v1/sessions/sess_p3", SessionStateResponse.class);
        assertEquals(HttpStatus.OK, sessResp.getStatusCode());
        assertEquals(120L, sessResp.getBody().sessionDurationSec());
        assertEquals(2L, sessResp.getBody().uniqueProductsViewed());
        assertEquals("ACTIVE", sessResp.getBody().cartStatus());
        assertEquals(2, sessResp.getBody().cartCycle());

        ResponseEntity<ApiErrorResponse> missingSess = restTemplate.getForEntity(
                "/api/v1/sessions/sess_missing", ApiErrorResponse.class);
        assertEquals(HttpStatus.NOT_FOUND, missingSess.getStatusCode());
        assertEquals("SESSION_NOT_FOUND", missingSess.getBody().errorCode());
    }

    @Test
    void cartAbandonWorkerHandlesCrashBeforeMongoAckViaLeaseAndRecoversIdempotently() {
        long nowMs = Instant.now().toEpochMilli();
        String sessionId = "sess_abandon_crash_1";
        String cartKey = PREFIX + "cart:active:" + sessionId;
        String pendingKey = PREFIX + "cart:abandon:pending";

        redisTemplate.opsForHash().putAll(cartKey, Map.of(
                "user_id", "u_abandon",
                "status", "ACTIVE",
                "cart_cycle", "1",
                "items_json", "{\"laptop_001\":{\"qty\":2,\"unit_price_minor\":1850000025}}",
                "item_count", "2",
                "cart_value_minor", "3700000050",
                "last_activity_ts_ms", String.valueOf(nowMs - 1_900_000L)
        ));
        redisTemplate.opsForZSet().add(pendingKey, sessionId, nowMs - 5_000L);

        // 1. Simulate crash / MongoDB failure during emit -> transitions to ABANDON_EMIT_PENDING, stays in pending queue
        doThrow(new DataAccessResourceFailureException("timeout", new MongoTimeoutException("Simulated down")))
                .when(mongoTemplate).insert(any(EventDocument.class));
        try {
            int emitted = abandonWorker.pollAndEmit();
            assertEquals(0, emitted);
            assertEquals("ABANDON_EMIT_PENDING", redisTemplate.opsForHash().get(cartKey, "status"));
            assertNotNull(redisTemplate.opsForZSet().score(pendingKey, sessionId));
            assertEquals(0L, mongoTemplate.getCollection("events").countDocuments());
        } finally {
            reset(mongoTemplate);
        }

        // 2. While lease is still active in future, pollAndEmit does not double-claim
        assertEquals(0, abandonWorker.pollAndEmit());

        // 3. Simulate lease expiration -> worker retries, persists Decimal128 cart_abandon, marks ABANDONED
        redisTemplate.opsForHash().put(cartKey, "lease_until_ms", String.valueOf(nowMs - 1_000L));
        redisTemplate.opsForZSet().add(pendingKey, sessionId, nowMs - 1_000L);

        int recovered = abandonWorker.pollAndEmit();
        assertEquals(1, recovered);
        assertEquals("ABANDONED", redisTemplate.opsForHash().get(cartKey, "status"));
        assertNull(redisTemplate.opsForZSet().score(pendingKey, sessionId));

        Document persisted = mongoTemplate.getCollection("events")
                .find(new Document("event_id", "evt_abandon_" + sessionId + "_c1")).first();
        assertNotNull(persisted);
        assertEquals("cart_abandon", persisted.getString("event_type"));
        assertEquals("system_inferrer", persisted.getString("source"));
        assertFalse(persisted.containsKey("expires_at"));
        Document payload = persisted.get("payload", Document.class);
        assertEquals(new BigDecimal("37000000.50"),
                payload.get("cart_value", Decimal128.class).bigDecimalValue());

        // 4. Simulate DuplicateKeyException race (MongoDB already persisted, Redis still ABANDON_EMIT_PENDING)
        redisTemplate.opsForHash().put(cartKey, "status", "ABANDON_EMIT_PENDING");
        redisTemplate.opsForHash().put(cartKey, "lease_until_ms", "0");
        redisTemplate.opsForZSet().add(pendingKey, sessionId, nowMs - 1_000L);
        assertEquals(1, abandonWorker.pollAndEmit());
        assertEquals("ABANDONED", redisTemplate.opsForHash().get(cartKey, "status"));
        assertNull(redisTemplate.opsForZSet().score(pendingKey, sessionId));
        assertEquals(1L, mongoTemplate.getCollection("events").countDocuments());
    }
}
