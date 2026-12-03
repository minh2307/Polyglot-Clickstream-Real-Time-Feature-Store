package com.clickstream.api.filter;

import com.clickstream.api.config.AppProperties;
import com.clickstream.api.dto.IngestionResponses.ApiErrorResponse;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 2)
@ConditionalOnProperty(name = {"app.redis.enabled", "app.rate-limit.enabled"}, havingValue = "true")
public class IngestRateLimitFilter extends OncePerRequestFilter {

    private final StringRedisTemplate redis;
    private final ObjectMapper mapper;
    private final Clock clock;
    private final String prefix;
    private final String credential;
    private final String capacity;
    private final String refill;
    private final long window;
    private final DefaultRedisScript<Long> takeToken = new DefaultRedisScript<>();

    public IngestRateLimitFilter(StringRedisTemplate redis, ObjectMapper mapper, Clock clock, AppProperties app,
            @Value("${app.rate-limit.capacity}") int capacity,
            @Value("${app.rate-limit.refill-per-second}") int refill) {
        if (capacity < 1 || refill < 1) {
            throw new IllegalArgumentException("Rate limit capacity and refill must be positive");
        }
        this.redis = redis;
        this.mapper = mapper;
        this.clock = clock;
        this.prefix = app.getRedis().getKeyPrefix() + "rate-limit:ingest:";
        this.credential = app.getSecurity().isApiKeyEnabled()
                ? "credential:" + hash(app.getSecurity().getApiKey()) : null;
        this.capacity = Integer.toString(capacity);
        this.refill = Integer.toString(refill);
        this.window = (capacity + (long) refill - 1) / refill;
        takeToken.setLocation(new ClassPathResource("lua/take_ingest_token.lua"));
        takeToken.setResultType(Long.class);
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String path = request.getRequestURI().substring(request.getContextPath().length());
        return !"POST".equals(request.getMethod())
                || !("/api/v1/events".equals(path) || "/api/v1/events/batch".equals(path));
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String identity = credential == null ? "peer:" + hash(request.getRemoteAddr()) : credential;
        Long retry;
        try {
            retry = redis.execute(takeToken, List.of(prefix + identity), capacity, refill);
        } catch (DataAccessException ex) {
            retry = null;
        }
        if (retry == null) {
            writeError(request, response, HttpStatus.SERVICE_UNAVAILABLE,
                    "STORAGE_UNAVAILABLE", "Rate limiter storage is unavailable");
        } else if (retry > 0) {
            response.setHeader("Retry-After", retry.toString());
            response.setHeader("RateLimit-Policy", "\"ingest\";q=" + capacity + ";w=" + window);
            response.setHeader("RateLimit", "\"ingest\";a=0;w=" + window);
            writeError(request, response, HttpStatus.TOO_MANY_REQUESTS,
                    "RATE_LIMITED", "Ingestion rate limit exceeded");
        } else {
            chain.doFilter(request, response);
        }
    }

    private static String hash(String value) {
        try {
            var digest = java.security.MessageDigest.getInstance("SHA-256");
            return java.util.HexFormat.of().formatHex(digest.digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (java.security.NoSuchAlgorithmException ex) {
            throw new IllegalStateException(ex);
        }
    }

    private void writeError(HttpServletRequest request, HttpServletResponse response,
            HttpStatus status, String code, String message) throws IOException {
        response.setStatus(status.value());
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        mapper.writeValue(response.getWriter(),
                new ApiErrorResponse(Instant.now(clock), status.value(), code, message, List.of(),
                        request.getRequestURI()));
    }
}
