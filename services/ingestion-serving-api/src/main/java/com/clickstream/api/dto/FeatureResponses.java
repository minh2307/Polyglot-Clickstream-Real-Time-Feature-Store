package com.clickstream.api.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import java.util.List;

/**
 * Response DTOs for Phase 3 Online Feature Store & Serving APIs.
 */
public final class FeatureResponses {

    private FeatureResponses() {}

    public record TrendingItem(
            int rank,
            @JsonProperty("product_id") String productId,
            double score
    ) {}

    public record TrendingProductsResponse(
            String window,
            String granularity,
            @JsonProperty("as_of") Instant asOf,
            List<TrendingItem> items
    ) {}

    public record RecentViewsResponse(
            @JsonProperty("user_id") String userId,
            @JsonProperty("product_ids") List<String> productIds
    ) {}

    public record UserFeatureVector(
            @JsonProperty("total_views_1h") long totalViews1h,
            @JsonProperty("search_count_1h") long searchCount1h,
            @JsonProperty("cart_add_count_24h") long cartAddCount24h
    ) {}

    public record UserFeaturesResponse(
            @JsonProperty("user_id") String userId,
            @JsonProperty("as_of") Instant asOf,
            UserFeatureVector features
    ) {}

    public record ProductFeatureVector(
            @JsonProperty("view_count_1h") long viewCount1h,
            @JsonProperty("cart_count_1h") long cartCount1h,
            @JsonProperty("view_to_cart_rate_1h") double viewToCartRate1h
    ) {}

    public record ProductFeaturesResponse(
            @JsonProperty("product_id") String productId,
            @JsonProperty("as_of") Instant asOf,
            ProductFeatureVector features
    ) {}

    public record SessionStateResponse(
            @JsonProperty("session_id") String sessionId,
            @JsonProperty("user_id") String userId,
            @JsonProperty("session_duration_sec") long sessionDurationSec,
            @JsonProperty("unique_products_viewed") long uniqueProductsViewed,
            @JsonProperty("event_count") long eventCount,
            @JsonProperty("last_event_type") String lastEventType,
            @JsonProperty("cart_status") String cartStatus,
            @JsonProperty("cart_cycle") int cartCycle
    ) {}
}
