package com.clickstream.api.service;

import com.clickstream.api.config.AppProperties;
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
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

/**
 * Serves real-time Online Features, approximate rolling trending, recent views, and session state from Redis.
 */
@Service
public class OnlineFeatureService {

    private static final long ONE_HOUR_MS = 3_600_000L;
    private static final long TWENTY_FOUR_HOURS_MS = 86_400_000L;
    private static final int TRENDING_BUCKETS_1H = 13;
    private static final long BUCKET_STEP_SEC = 300L;

    private final StringRedisTemplate redisTemplate;
    private final AppProperties properties;
    private final Clock clock;
    private final DefaultRedisScript<List> trendingScript;

    public OnlineFeatureService(
            StringRedisTemplate redisTemplate,
            AppProperties properties,
            Clock clock) {
        this.redisTemplate = redisTemplate;
        this.properties = properties;
        this.clock = clock;
        this.trendingScript = new DefaultRedisScript<>();
        this.trendingScript.setLocation(new ClassPathResource("lua/query_trending_1h.lua"));
        this.trendingScript.setResultType(List.class);
    }

    public TrendingProductsResponse getTrendingProducts(String window, int limit) {
        if (!"1h".equalsIgnoreCase(window)) {
            throw new EventValidationException("VALIDATION_ERROR", "Only window=1h is supported");
        }
        if (limit < 1 || limit > 50) {
            throw new EventValidationException("VALIDATION_ERROR", "limit must be between 1 and 50");
        }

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

        List<TrendingItem> items = new ArrayList<>();
        if (raw != null) {
            int rank = 1;
            for (int i = 0; i + 1 < raw.size(); i += 2) {
                String productId = String.valueOf(raw.get(i));
                double score = Double.parseDouble(String.valueOf(raw.get(i + 1)));
                items.add(new TrendingItem(rank++, productId, score));
            }
        }
        return new TrendingProductsResponse("1h", "5m_bucket_13_approx", now, items);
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
        long asOfMs = asOf.toEpochMilli();
        String p = properties.getRedis().getKeyPrefix();

        long views1h = countRollingWindow(p + "feature:user:" + userId + ":views", asOfMs, ONE_HOUR_MS, prune);
        long searches1h = countRollingWindow(p + "feature:user:" + userId + ":searches", asOfMs, ONE_HOUR_MS, prune);
        long cartAdds24h = countRollingWindow(p + "feature:user:" + userId + ":cart_adds", asOfMs, TWENTY_FOUR_HOURS_MS, prune);

        return new UserFeaturesResponse(userId, asOf, new UserFeatureVector(views1h, searches1h, cartAdds24h));
    }

    public ProductFeaturesResponse getProductFeatures(String productId, Instant explicitAsOf) {
        boolean prune = explicitAsOf == null;
        Instant asOf = explicitAsOf != null ? explicitAsOf : Instant.now(clock);
        long asOfMs = asOf.toEpochMilli();
        String p = properties.getRedis().getKeyPrefix();

        long views1h = countRollingWindow(p + "feature:product:" + productId + ":views", asOfMs, ONE_HOUR_MS, prune);
        long carts1h = countRollingWindow(p + "feature:product:" + productId + ":cart_adds", asOfMs, ONE_HOUR_MS, prune);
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

    private long countRollingWindow(String key, long asOfMs, long windowMs, boolean pruneExpired) {
        long minInclusive = asOfMs - windowMs;
        if (pruneExpired) {
            redisTemplate.opsForZSet().removeRangeByScore(
                    key,
                    Double.NEGATIVE_INFINITY,
                    (double) (minInclusive - 1L)
            );
        }
        Long count = redisTemplate.opsForZSet().count(key, minInclusive, asOfMs);
        return count != null ? count : 0L;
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
