package com.clickstream.api.integration;

import com.clickstream.api.config.ExactTrendingRedis;
import com.clickstream.api.filter.IngestRateLimitFilter;
import com.clickstream.api.service.CartAbandonWorker;
import com.clickstream.api.service.OnlineFeatureService;
import com.clickstream.api.dto.FeatureResponses.TrendingProductsResponse;
import com.fasterxml.jackson.core.util.JsonRecyclerPools;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.ApplicationContext;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.doAnswer;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"app.abandon.worker-enabled=true", "app.abandon.poll-interval-ms=150",
                "app.redis.key-prefix=phase7worker:"})
@AutoConfigureObservability
class Phase7RuntimeIntegrationTest {
    private static final String DB = "phase7_runtime_it";
    private static String uri;

    @Autowired private TestRestTemplate http;
    @Autowired private StringRedisTemplate redis;
    @Autowired private MongoTemplate mongo;
    @Autowired private ApplicationContext context;
    @Autowired private ObjectMapper objectMapper;
    @MockitoSpyBean private OnlineFeatureService online;
    @MockitoSpyBean private CartAbandonWorker worker;

    @DynamicPropertySource
    static void settings(DynamicPropertyRegistry registry) {
        uri = TestMongoSchemaSupport.resolveAndInit(DB);
        registry.add("spring.data.mongodb.uri", () -> uri);
    }

    @org.junit.jupiter.api.AfterAll
    static void cleanup() {
        TestMongoSchemaSupport.cleanup(uri, DB);
    }

    @Test
    void reusesBoundedJsonBuffersAcrossVirtualThreadsWithExactDecimals() throws Exception {
        assertThat(objectMapper.getFactory()._getRecyclerPool())
                .isInstanceOf(JsonRecyclerPools.BoundedPool.class);
        var amount = new BigDecimal("9999999999999999.99");
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var tasks = IntStream.range(0, 128)
                    .<Callable<BigDecimal>>mapToObj(i -> () -> {
                        var bytes = objectMapper.writeValueAsBytes(Map.of("amount", amount));
                        return objectMapper.readTree(bytes).get("amount").decimalValue();
                    }).toList();
            for (var result : executor.invokeAll(tasks)) {
                assertThat(result.get()).isEqualByComparingTo(amount);
            }
        }
    }

    @Test
    void servesRequestsOnVirtualThreadsAndExposesRealPrometheusSamples() {
        AtomicBoolean virtual = new AtomicBoolean();
        doAnswer(invocation -> {
            virtual.set(Thread.currentThread().isVirtual());
            return new TrendingProductsResponse("1h", "5m_bucket_13_approx", Instant.now(), List.of());
        }).when(online).getTrendingProducts("1h", 10);
        assertThat(context.getBeansOfType(IngestRateLimitFilter.class)).isEmpty();
        assertThat(context.getBeansOfType(ExactTrendingRedis.class)).isEmpty();
        var exactDisabled = http.getForEntity("/api/v1/trending/products?precision=exact", String.class);
        assertThat(exactDisabled.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(exactDisabled.getBody()).contains("STORAGE_UNAVAILABLE");
        assertThat(http.getForEntity("/api/v1/trending/products", String.class).getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(virtual).isTrue();
        var missing = http.getForEntity("/api/v1/users/unknown/features", String.class);
        assertThat(missing.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(missing.getBody()).contains("NOT_FOUND");
        var scrape = http.getForEntity("/actuator/prometheus", String.class);
        assertThat(scrape.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(scrape.getHeaders().getContentType().toString())
                .matches("(text/plain|application/openmetrics-text).*");
        assertThat(scrape.getBody()).containsPattern("(?m)^jvm_memory_used_bytes\\{.*")
                .containsPattern("(?m)^http_server_requests_seconds_count\\{[^\\n]*uri=\"/api/v1/trending/products\"[^\\n]*} 1(?:\\.0)?$");
    }

    @Test
    void scheduledWorkerPersistsAbandonmentOnVirtualThread() {
        AtomicBoolean virtual = new AtomicBoolean();
        doAnswer(invocation -> {
            virtual.set(Thread.currentThread().isVirtual());
            return invocation.callRealMethod();
        }).when(worker).pollAndEmit();

        long now = Instant.now().toEpochMilli();
        String session = "sess_" + java.util.UUID.randomUUID().toString().replace("-", "");
        String cart = "phase7worker:cart:active:" + session;
        String pending = "phase7worker:cart:abandon:pending";
        redis.opsForHash().putAll(cart, Map.of("user_id", "u_phase7", "status", "ACTIVE",
                "cart_cycle", "1", "items_json", "{\"product\":{\"qty\":1,\"unit_price_minor\":100}}",
                "item_count", "1", "cart_value_minor", "100", "last_activity_ts_ms", Long.toString(now - 1_900_000)));
        redis.opsForZSet().add(pending, session, now - 1_000);
        try {
            await().atMost(java.time.Duration.ofSeconds(8)).untilAsserted(() -> {
                assertThat(redis.opsForHash().get(cart, "status")).isEqualTo("ABANDONED");
                assertThat(mongo.getCollection("events").find(
                        new org.bson.Document("event_id", "evt_abandon_" + session + "_c1")).first()).isNotNull();
                assertThat(virtual).isTrue();
            });
        } finally {
            redis.delete(cart);
            redis.opsForZSet().remove(pending, session);
        }
    }
}
