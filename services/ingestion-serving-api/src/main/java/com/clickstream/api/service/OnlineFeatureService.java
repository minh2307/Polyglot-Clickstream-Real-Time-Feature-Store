package com.clickstream.api.service;

import com.clickstream.api.config.AppProperties;
import com.clickstream.api.config.ExactTrendingRedis;
import com.clickstream.api.dto.FeatureResponses.ProductFeatureVector;
import com.clickstream.api.dto.FeatureResponses.ProductFeaturesResponse;
import com.clickstream.api.dto.FeatureResponses.RecentViewsResponse;
import com.clickstream.api.dto.FeatureResponses.SessionStateResponse;
import com.clickstream.api.dto.FeatureResponses.TrendingItem;
import com.clickstream.api.dto.FeatureResponses.TrendingProductsResponse;
import com.clickstream.api.dto.FeatureResponses.UserFeatureVector;
import com.clickstream.api.dto.FeatureResponses.UserFeaturesResponse;
import com.clickstream.api.exception.EventValidationException;
import com.clickstream.api.exception.ResourceNotFoundException;
import com.clickstream.api.exception.StorageUnavailableException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Clock;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

/**
 * Serves real-time Online Features, approximate rolling trending, recent views, and session state from Redis.
 */
@Service
public class OnlineFeatureService {

    private static final String ONE_HOUR_MS = "3600000";
    private static final String TWENTY_FOUR_HOURS_MS = "86400000";
    private static final int TRENDING_BUCKETS_1H = 13;
    private static final long BUCKET_STEP_SEC = 300L;

    private final StringRedisTemplate redisTemplate;
    private final AppProperties properties;
    private Supplier<StringRedisTemplate> exactRedis;
    private final Clock clock;
    private final DefaultRedisScript<List> trendingScript;
    private final DefaultRedisScript<List> rollingScript;
    private final DefaultRedisScript<List> exactTrendingScript;

    public OnlineFeatureService(
            StringRedisTemplate redisTemplate,
            AppProperties properties,
            Clock clock) {
        this.redisTemplate = redisTemplate;
        this.exactRedis = () -> redisTemplate;
        this.properties = properties;
        this.clock = clock;
        this.trendingScript = new DefaultRedisScript<>();
        this.trendingScript.setLocation(new ClassPathResource("lua/query_trending_1h.lua"));
        this.trendingScript.setResultType(List.class);
        this.exactTrendingScript = new DefaultRedisScript<>();
        this.exactTrendingScript.setLocation(new ClassPathResource("lua/query_trending_exact.lua"));
        this.exactTrendingScript.setResultType(List.class);
        this.rollingScript = new DefaultRedisScript<>();
        this.rollingScript.setLocation(new ClassPathResource("lua/query_rolling_features.lua"));
        this.rollingScript.setResultType(List.class);
    }

    @Autowired
    void configureExactRedis(ObjectProvider<ExactTrendingRedis> store) {
        this.exactRedis = () -> {
            ExactTrendingRedis configured = store.getIfAvailable();
            return configured == null ? redisTemplate : configured.template();
        };
    }

    public TrendingProductsResponse getTrendingProducts(String window, int limit) {
        validateTrending(window, limit);

        Instant now = Instant.now(clock);
        long nowSec = now.getEpochSecond();
        long currentBucket = (nowSec / BUCKET_STEP_SEC) * BUCKET_STEP_SEC;
        String p = properties.getRedis().getKeyPrefix();

        List<String> keys = new ArrayList<>(1 + TRENDING_BUCKETS_1H);
        keys.add(p + "trending:products:1h:cache");
        for (int i = TRENDING_BUCKETS_1H - 1; i >= 0; i--) {
            long bucketEpoch = currentBucket - (i * BUCKET_STEP_SEC);
            keys.add(p + "trending:products:5m:" + bucketEpoch);
        }

        @SuppressWarnings("unchecked")
        List<Object> raw = redisTemplate.execute(
                trendingScript,
                keys,
                String.valueOf(properties.getRedis().getTrendingCacheTtlSeconds()),
                String.valueOf(limit)
        );

        return new TrendingProductsResponse("1h", "5m_bucket_13_approx", now, trendingItems(raw, 0));
    }

    public TrendingProductsResponse getExactTrendingProducts(String window, int limit, String requestedCutoff) {
        validateTrending(window, limit);
        Instant explicit;
        String endMillis;
        try {
            explicit = requestedCutoff == null ? null : Instant.parse(requestedCutoff);
            endMillis = explicit == null ? "" : Long.toString(explicit.toEpochMilli());
        } catch (DateTimeParseException | ArithmeticException ex) {
            throw new EventValidationException("VALIDATION_ERROR", "as_of must be a valid ISO-8601 instant");
        }
        if (!properties.getStreaming().isExactEnabled()) {
            throw new StorageUnavailableException("Exact trending is unavailable", null);
        }
        String fractional = explicit != null && explicit.getNano() % 1_000_000 != 0 ? "1" : "0";
        String prefix = properties.getRedis().getKeyPrefix() + "streaming:v2:";
        List<?> raw;
        try {
            raw = exactRedis.get().execute(exactTrendingScript,
                    List.of(prefix + "ready", prefix + "events", prefix + "cache"),
                    endMillis, fractional, String.valueOf(limit));
        } catch (DataAccessException ex) {
            throw new StorageUnavailableException("Exact trending is unavailable", ex);
        }
        if (raw == null || raw.isEmpty()) {
            throw new StorageUnavailableException("Exact trending cutoff is unavailable", null);
        }
        Instant asOf = explicit != null ? explicit : Instant.ofEpochMilli(((Number) raw.getFirst()).longValue());
        return new TrendingProductsResponse("1h", "event_time_exact_3600s", asOf, trendingItems(raw, 1));
    }

    private static void validateTrending(String window, int limit) {
        if (!"1h".equalsIgnoreCase(window)) {
            throw new EventValidationException("VALIDATION_ERROR", "Only window=1h is supported");
        }
        if (limit < 1 || limit > 50) {
            throw new EventValidationException("VALIDATION_ERROR", "limit must be between 1 and 50");
        }
    }

    private static List<TrendingItem> trendingItems(List<?> raw, int start) {
        List<TrendingItem> items = new ArrayList<>();
        if (raw != null) {
            int rank = 1;
            for (int i = start; i + 1 < raw.size(); i += 2) {
                String productId = String.valueOf(raw.get(i));
                double score = Double.parseDouble(String.valueOf(raw.get(i + 1)));
                items.add(new TrendingItem(rank++, productId, score));
            }
        }
        return items;
    }

    public RecentViewsResponse getRecentViews(String userId, int limit) {
        if (limit < 1 || limit > 20) {
            throw new EventValidationException("VALIDATION_ERROR", "limit must be between 1 and 20");
        }
        String key = properties.getRedis().getKeyPrefix() + "user:" + userId + ":recent_views";
        List<String> productIds = redisTemplate.opsForList().range(key, 0, limit - 1);
        return new RecentViewsResponse(userId, productIds == null ? List.of() : productIds);
    }

    public UserFeaturesResponse getUserFeatures(String userId, Instant explicitAsOf) {
        boolean prune = explicitAsOf == null;
        Instant asOf = explicitAsOf != null ? explicitAsOf : Instant.now(clock);
        String prefix = properties.getRedis().getKeyPrefix() + "feature:user:" + userId;
        List<?> counts = redisTemplate.execute(rollingScript,
                List.of(prefix + ":views", prefix + ":searches", prefix + ":cart_adds"),
                Long.toString(asOf.toEpochMilli()), prune ? "1" : "0", ONE_HOUR_MS, ONE_HOUR_MS, TWENTY_FOUR_HOURS_MS);
        return new UserFeaturesResponse(userId, asOf,
                new UserFeatureVector(countAt(counts, 0), countAt(counts, 1), countAt(counts, 2)));
    }

    public ProductFeaturesResponse getProductFeatures(String productId, Instant explicitAsOf) {
        boolean prune = explicitAsOf == null;
        Instant asOf = explicitAsOf != null ? explicitAsOf : Instant.now(clock);
        String prefix = properties.getRedis().getKeyPrefix() + "feature:product:" + productId;
        List<?> counts = redisTemplate.execute(rollingScript, List.of(prefix + ":views", prefix + ":cart_adds"),
                Long.toString(asOf.toEpochMilli()), prune ? "1" : "0", ONE_HOUR_MS, ONE_HOUR_MS);
        long views1h = countAt(counts, 0);
        long carts1h = countAt(counts, 1);
        double rate = views1h > 0
                ? BigDecimal.valueOf((double) carts1h / views1h).setScale(4, RoundingMode.HALF_UP).doubleValue()
                : 0.0;

        return new ProductFeaturesResponse(productId, asOf, new ProductFeatureVector(views1h, carts1h, rate));
    }

    public SessionStateResponse getSessionState(String sessionId) {
        String p = properties.getRedis().getKeyPrefix();
        String sessKey = p + "session:" + sessionId;
        Map<Object, Object> entries = redisTemplate.opsForHash().entries(sessKey);
        if (entries.isEmpty()) {
            throw new ResourceNotFoundException("SESSION_NOT_FOUND", "Session not found or expired: " + sessionId);
        }

        String userId = String.valueOf(entries.getOrDefault("user_id", ""));
        long firstTs = parseLong(entries.get("first_event_ts_ms"), 0L);
        long lastTs = parseLong(entries.get("last_event_ts_ms"), firstTs);
        long durationSec = Math.max(0L, (lastTs - firstTs) / 1000L);
        long eventCount = parseLong(entries.get("event_count"), 0L);
        String lastEventType = String.valueOf(entries.getOrDefault("last_event_type", ""));

        Long uniqueViewed = redisTemplate.opsForSet().size(p + "session:" + sessionId + ":viewed_products");
        Map<Object, Object> cartEntries = redisTemplate.opsForHash().entries(p + "cart:active:" + sessionId);
        String cartStatus = cartEntries.isEmpty()
                ? "EMPTY"
                : String.valueOf(cartEntries.getOrDefault("status", "EMPTY"));
        int cartCycle = cartEntries.isEmpty()
                ? 1
                : (int) parseLong(cartEntries.get("cart_cycle"), 1L);

        return new SessionStateResponse(
                sessionId,
                userId,
                durationSec,
                uniqueViewed != null ? uniqueViewed : 0L,
                eventCount,
                lastEventType,
                cartStatus,
                cartCycle
        );
    }

    private static long countAt(List<?> counts, int index) {
        return counts == null ? 0 : ((Number) counts.get(index)).longValue();
    }

    private static long parseLong(Object raw, long fallback) {
        if (raw == null) {
            return fallback;
        }
        try {
            return Long.parseLong(String.valueOf(raw));
        } catch (NumberFormatException ex) {
            return fallback;
        }
    }
}
