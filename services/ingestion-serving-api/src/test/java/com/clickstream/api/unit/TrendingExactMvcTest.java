package com.clickstream.api.unit;

import com.clickstream.api.config.AppProperties;
import com.clickstream.api.controller.OnlineFeatureController;
import com.clickstream.api.exception.GlobalExceptionHandler;
import com.clickstream.api.service.OnlineFeatureService;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.http.converter.json.Jackson2ObjectMapperBuilder;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class TrendingExactMvcTest {
    private static final String ROUTE = "/api/v1/trending/products";
    private static final Instant NOW = Instant.parse("2026-12-04T12:00:00Z");
    private static final Instant WATERMARK = NOW.minusSeconds(300);
    private static final List<String> KEYS = List.of("streaming:v2:ready", "streaming:v2:events", "streaming:v2:cache");
    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    private final AppProperties properties = exactEnabledProperties();
    private final Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);

    private static AppProperties exactEnabledProperties() {
        AppProperties props = new AppProperties();
        props.getStreaming().setExactEnabled(true);
        return props;
    }
    private final MockMvc mvc = MockMvcBuilders.standaloneSetup(
            new OnlineFeatureController(new OnlineFeatureService(redis, properties, clock)))
            .setMessageConverters(new MappingJackson2HttpMessageConverter(
                    Jackson2ObjectMapperBuilder.json().featuresToDisable(
                            com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS).build()))
            .setControllerAdvice(new GlobalExceptionHandler(clock, properties)).build();

    @Test
    void defaultKeepsV1PayloadAndIgnoresAsOf() throws Exception {
        mvc.perform(get(ROUTE).param("as_of", "ignored-by-v1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.granularity").value("5m_bucket_13_approx"))
                .andExpect(jsonPath("$.as_of").value(NOW.toString()))
                .andExpect(jsonPath("$.items").isEmpty());
    }

    @Test
    void exactWithoutCutoffReturnsFinalizedTimestampAndOrderedItems() throws Exception {
        exact("", "0", List.of(WATERMARK.toEpochMilli(), "alpha", "5", "beta", "5"));
        mvc.perform(get(ROUTE).param("precision", "exact"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.granularity").value("event_time_exact_3600s"))
                .andExpect(jsonPath("$.as_of").value(WATERMARK.toString()))
                .andExpect(jsonPath("$.items[0].product_id").value("alpha"))
                .andExpect(jsonPath("$.items[0].rank").value(1))
                .andExpect(jsonPath("$.items[1].product_id").value("beta"));
    }

    @Test
    void explicitExactUsesSubmillisecondWindowBounds() throws Exception {
        Instant cutoff = WATERMARK.minusSeconds(42).plusNanos(1);
        exact(Long.toString(cutoff.toEpochMilli()), "1", List.of(cutoff.toEpochMilli()));
        mvc.perform(get(ROUTE).param("precision", "exact").param("as_of", cutoff.toString()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.as_of").value(cutoff.toString()))
                .andExpect(jsonPath("$.items").isEmpty());
    }

    @Test
    void exactFailsClosedWhenProjectionIsMissingOrCutoffIsUnavailable() throws Exception {
        mvc.perform(get(ROUTE).param("precision", "exact"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error_code").value("STORAGE_UNAVAILABLE"));
        Instant future = WATERMARK.plusNanos(1);
        exact(Long.toString(future.toEpochMilli()), "1", List.of());
        mvc.perform(get(ROUTE).param("precision", "exact").param("as_of", future.toString()))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error_code").value("STORAGE_UNAVAILABLE"));
    }

    @Test
    void exactFailsClosedWhenRedisIsUnavailableAndInvalidCutoffIsBadRequest() throws Exception {
        when(redis.execute(any(RedisScript.class), eq(KEYS), eq(""), eq("0"), eq("10")))
                .thenThrow(new RedisConnectionFailureException("private Redis address"));
        mvc.perform(get(ROUTE).param("precision", "exact"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.message").value("Exact trending is unavailable"));
        mvc.perform(get(ROUTE).param("precision", "exact").param("as_of", "yesterday"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error_code").value("VALIDATION_ERROR"));
    }

    @Test
    void exactFailsClosedWhenStreamingExactModeIsDisabledWithoutTouchingRedis() throws Exception {
        properties.getStreaming().setExactEnabled(false);
        try {
            mvc.perform(get(ROUTE).param("precision", "exact"))
                    .andExpect(status().isServiceUnavailable())
                    .andExpect(jsonPath("$.status").value(503))
                    .andExpect(jsonPath("$.error_code").value("STORAGE_UNAVAILABLE"))
                    .andExpect(jsonPath("$.message").value("Exact trending is unavailable"))
                    .andExpect(jsonPath("$.path").value(ROUTE));
            verifyNoInteractions(redis);
        } finally {
            properties.getStreaming().setExactEnabled(true);
        }
    }

    @SuppressWarnings("unchecked")
    private void exact(String end, String fractional, List<?> result) {
        when(redis.execute(any(RedisScript.class), eq(KEYS), eq(end), eq(fractional), eq("10")))
                .thenReturn(new ArrayList<>(result));
    }
}
