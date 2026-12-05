package com.clickstream.api.integration;

import com.clickstream.api.config.AppProperties;
import com.clickstream.api.controller.EventIngestionController;
import com.clickstream.api.filter.IngestRateLimitFilter;
import com.clickstream.api.service.EventIngestionService;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest(properties = {"app.redis.enabled=true", "app.rate-limit.enabled=true",
        "app.rate-limit.capacity=2", "app.rate-limit.refill-per-second=1",
        "app.redis.key-prefix=phase7rate:", "app.security.api-key-enabled=true",
        "app.security.api-key=phase7-test-key"})
@AutoConfigureMockMvc
class IngestRateLimitIntegrationTest {
    @Autowired private MockMvc mvc;
    @Autowired private StringRedisTemplate redis;
    @Autowired private ObjectMapper mapper;

    @Test
    void authenticatedRoutesShareBurstBucketAndRefillInRedis() throws Exception {
        Set<String> keys = redis.keys("phase7rate:rate-limit:ingest:*");
        if (keys != null && !keys.isEmpty()) {
            redis.delete(keys);
        }
        mvc.perform(post("/api/v1/events")).andExpect(status().isUnauthorized());
        mvc.perform(post("/api/v1/events").header("X-API-Key", "phase7-test-key"))
                .andExpect(status().isBadRequest());
        mvc.perform(post("/api/v1/events/batch").header("X-API-Key", "phase7-test-key"))
                .andExpect(status().isBadRequest());
        mvc.perform(post("/api/v1/events").header("X-API-Key", "phase7-test-key"))
                .andExpect(status().isTooManyRequests())
                .andExpect(header().string("Retry-After", "1"))
                .andExpect(header().string("RateLimit-Policy", "\"ingest\";q=2;w=2"))
                .andExpect(header().string("RateLimit", "\"ingest\";a=0;w=2"))
                .andExpect(jsonPath("$.error_code").value("RATE_LIMITED"));
        await().atMost(java.time.Duration.ofSeconds(4)).untilAsserted(() ->
                mvc.perform(post("/api/v1/events/batch").header("X-API-Key", "phase7-test-key"))
                        .andExpect(status().isBadRequest()));
    }

    @Test
    void redisConnectionFailureReturns503ForIngestion() throws Exception {
        var factory = new LettuceConnectionFactory("127.0.0.1", 1);
        factory.afterPropertiesSet();
        try {
            var limiter = new IngestRateLimitFilter(new StringRedisTemplate(factory), mapper,
                    Clock.systemUTC(), new AppProperties(), 100, 100);
            MockMvc isolated = MockMvcBuilders.standaloneSetup(new EventIngestionController(mock(EventIngestionService.class)))
                    .addFilters(limiter).build();
            isolated.perform(post("/api/v1/events"))
                    .andExpect(status().isServiceUnavailable())
                    .andExpect(jsonPath("$.error_code").value("STORAGE_UNAVAILABLE"));
        } finally {
            factory.destroy();
        }
    }
}
