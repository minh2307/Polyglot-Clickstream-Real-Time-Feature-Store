package com.clickstream.api.filter;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.Locale;
import java.util.concurrent.ThreadLocalRandom;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class TraceFilter extends OncePerRequestFilter {
    public static final String HEADER = "X-Trace-Id";
    public static final String TRACE_KEY = "trace_id";
    private static final Pattern HEX_ID = Pattern.compile("[0-9A-Fa-f]{32}");
    private static final String ZERO_TRACE = "0".repeat(32);
    private static final HexFormat HEX = HexFormat.of();
    private static final Logger LOG = LoggerFactory.getLogger(TraceFilter.class);
    private final Path recoveryGate;

    public TraceFilter(@Value("${APP_FEATURE_RECOVERY_FILE:}") String recoveryFile) {
        recoveryGate = recoveryFile.isBlank() ? null : Path.of(recoveryFile);
    }

    static String traceId(String supplied) {
        if (supplied != null && HEX_ID.matcher(supplied).matches() && !supplied.equals(ZERO_TRACE)) {
            return supplied.toLowerCase(Locale.ROOT);
        }
        ThreadLocalRandom rng = ThreadLocalRandom.current();
        return HEX.toHexDigits(rng.nextLong()) + HEX.toHexDigits(rng.nextLong());
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String previous = MDC.get(TRACE_KEY);
        String trace = traceId(request.getHeader(HEADER));
        MDC.put(TRACE_KEY, trace);
        response.setHeader(HEADER, trace);
        String contextPath = request.getContextPath();
        String uri = request.getRequestURI();
        String path = contextPath.isEmpty() ? uri : uri.substring(contextPath.length());
        try {
            if (recoveryGate != null && Files.exists(recoveryGate) && guardedPath(path)) {
                response.setStatus(HttpServletResponse.SC_SERVICE_UNAVAILABLE);
                response.setContentType("application/json");
                response.getWriter().write("{\"error_code\":\"FEATURES_REBUILDING\",\"trace_id\":\"" + trace + "\"}");
                return;
            }
            chain.doFilter(request, response);
        } finally {
            // Logs use fixed labels and omit request paths, payloads and headers.
            if ("POST".equals(request.getMethod()) && path.startsWith("/api/v1/events")) {
                LOG.info("event=ingestion_request trace_id={} status={}", trace, response.getStatus());
            }
            if (previous == null) {
                MDC.remove(TRACE_KEY);
            } else {
                MDC.put(TRACE_KEY, previous);
            }
        }
    }

    private static boolean guardedPath(String path) {
        return path.equals("/actuator/health/readiness") || path.startsWith("/api/v1/features/")
                || path.startsWith("/api/v1/trending/") || path.startsWith("/api/v1/sessions/")
                || path.startsWith("/api/v1/users/") && path.endsWith("/recent-views");
    }
}
