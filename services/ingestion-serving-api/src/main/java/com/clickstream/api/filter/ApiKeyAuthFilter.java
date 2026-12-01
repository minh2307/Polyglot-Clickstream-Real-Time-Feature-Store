package com.clickstream.api.filter;

import com.clickstream.api.config.AppProperties;
import com.clickstream.api.dto.IngestionResponses.ApiErrorResponse;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Enforces optional X-API-Key authentication on /api/v1/** endpoints when enabled.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 1)
public class ApiKeyAuthFilter extends OncePerRequestFilter {

    private final AppProperties properties;
    private final ObjectMapper objectMapper;
    private final Clock clock;

    public ApiKeyAuthFilter(AppProperties properties, ObjectMapper objectMapper, Clock clock) {
        this.properties = properties;
        this.objectMapper = objectMapper;
        this.clock = clock;
    }

    @PostConstruct
    void validateConfiguration() {
        if (properties.getSecurity().isApiKeyEnabled()
                && (properties.getSecurity().getApiKey() == null || properties.getSecurity().getApiKey().isBlank())) {
            throw new IllegalStateException(
                    "app.security.api-key must be non-blank when app.security.api-key-enabled=true");
        }
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        if (!properties.getSecurity().isApiKeyEnabled()) {
            return true;
        }
        String path = request.getRequestURI();
        return path == null || !path.startsWith("/api/v1/");
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain) throws ServletException, IOException {
        String headerName = properties.getSecurity().getApiKeyHeader();
        String expectedKey = properties.getSecurity().getApiKey();
        String providedKey = request.getHeader(headerName);

        if (providedKey == null || expectedKey == null || expectedKey.isBlank()
                || !MessageDigest.isEqual(
                        providedKey.getBytes(StandardCharsets.UTF_8),
                        expectedKey.getBytes(StandardCharsets.UTF_8))) {
            response.setStatus(HttpStatus.UNAUTHORIZED.value());
            response.setContentType(MediaType.APPLICATION_JSON_VALUE);
            response.setCharacterEncoding(StandardCharsets.UTF_8.name());
            ApiErrorResponse error = new ApiErrorResponse(
                    Instant.now(clock),
                    HttpStatus.UNAUTHORIZED.value(),
                    "UNAUTHORIZED",
                    "Missing or invalid API key",
                    List.of(),
                    request.getRequestURI()
            );
            objectMapper.writeValue(response.getWriter(), error);
            return;
        }

        filterChain.doFilter(request, response);
    }
}
