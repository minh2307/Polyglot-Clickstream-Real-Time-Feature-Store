package com.clickstream.api.controller;

import com.clickstream.api.dto.FeatureResponses.ProductFeaturesResponse;
import com.clickstream.api.dto.FeatureResponses.RecentViewsResponse;
import com.clickstream.api.dto.FeatureResponses.SessionStateResponse;
import com.clickstream.api.dto.FeatureResponses.TrendingProductsResponse;
import com.clickstream.api.dto.FeatureResponses.UserFeaturesResponse;
import com.clickstream.api.service.OnlineFeatureService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import java.time.Instant;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST endpoints for Phase 3 Online Feature Store and real-time serving queries.
 */
@RestController
@RequestMapping("/api/v1")
@Tag(name = "Online Feature Store", description = "Real-time Redis feature vectors, trending, recent views, and sessions")
public class OnlineFeatureController {

    private final OnlineFeatureService featureService;

    public OnlineFeatureController(OnlineFeatureService featureService) {
        this.featureService = featureService;
    }

    @GetMapping("/trending/products")
    @Operation(summary = "Get rolling 1h trending products, optionally at a finalized exact cutoff")
    public TrendingProductsResponse getTrendingProducts(
            @RequestParam(defaultValue = "1h") String window,
            @RequestParam(defaultValue = "10") int limit,
            @RequestParam(required = false) String precision,
            @RequestParam(required = false) String as_of) {
        if ("exact".equalsIgnoreCase(precision)) {
            return featureService.getExactTrendingProducts(window, limit, as_of);
        }
        return featureService.getTrendingProducts(window, limit);
    }

    @GetMapping("/users/{userId}/recent-views")
    @Operation(summary = "Get deduplicated recently viewed product IDs for a user")
    public RecentViewsResponse getRecentViews(
            @PathVariable String userId,
            @RequestParam(defaultValue = "10") int limit) {
        return featureService.getRecentViews(userId, limit);
    }

    @GetMapping("/features/users/{userId}")
    @Operation(summary = "Get exact rolling window online features for a user")
    public UserFeaturesResponse getUserFeatures(
            @PathVariable String userId,
            @RequestParam(required = false) Instant as_of) {
        return featureService.getUserFeatures(userId, as_of);
    }

    @GetMapping("/features/products/{productId}")
    @Operation(summary = "Get exact rolling window online features for a product")
    public ProductFeaturesResponse getProductFeatures(
            @PathVariable String productId,
            @RequestParam(required = false) Instant as_of) {
        return featureService.getProductFeatures(productId, as_of);
    }

    @GetMapping("/sessions/{sessionId}")
    @Operation(summary = "Get live session summary and active cart state")
    public SessionStateResponse getSessionState(@PathVariable String sessionId) {
        return featureService.getSessionState(sessionId);
    }
}
