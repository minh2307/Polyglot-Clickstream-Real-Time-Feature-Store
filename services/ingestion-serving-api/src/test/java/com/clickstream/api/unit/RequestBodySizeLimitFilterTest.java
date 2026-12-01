package com.clickstream.api.unit;

import com.clickstream.api.config.AppProperties;
import com.clickstream.api.filter.RequestBodySizeLimitFilter;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletInputStream;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import static org.junit.jupiter.api.Assertions.*;

class RequestBodySizeLimitFilterTest {

    private RequestBodySizeLimitFilter filter;
    private AppProperties props;

    @BeforeEach
    void setUp() {
        props = new AppProperties();
        props.getIngestion().setMaxBodyBytes(1024);
        ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
        Clock fixedClock = Clock.fixed(Instant.parse("2026-12-01T10:00:00Z"), ZoneOffset.UTC);
        filter = new RequestBodySizeLimitFilter(props, mapper, fixedClock);
    }

    @Test
    void rejectsContentLengthExceedingLimitWith413() throws Exception {
        MockHttpServletRequest req = new MockHttpServletRequest("POST", "/api/v1/events");
        req.setContent(new byte[2048]);
        MockHttpServletResponse res = new MockHttpServletResponse();

        FilterChain chain = (request, response) -> fail("Filter chain should not execute");
        filter.doFilter(req, res, chain);

        assertEquals(413, res.getStatus());
        assertTrue(res.getContentAsString().contains("PAYLOAD_TOO_LARGE"));
    }

    @Test
    void rejectsChunkedUnknownLengthExceedingLimitWith413() throws Exception {
        byte[] oversized = "x".repeat(1500).getBytes(StandardCharsets.UTF_8);
        MockHttpServletRequest req = new MockHttpServletRequest("POST", "/api/v1/events") {
            @Override
            public long getContentLengthLong() {
                return -1L;
            }

            @Override
            public int getContentLength() {
                return -1;
            }

            @Override
            public ServletInputStream getInputStream() {
                ByteArrayInputStream delegate = new ByteArrayInputStream(oversized);
                return new ServletInputStream() {
                    @Override
                    public boolean isFinished() {
                        return delegate.available() == 0;
                    }

                    @Override
                    public boolean isReady() {
                        return true;
                    }

                    @Override
                    public void setReadListener(ReadListener readListener) {}

                    @Override
                    public int read() {
                        return delegate.read();
                    }
                };
            }
        };
        MockHttpServletResponse res = new MockHttpServletResponse();

        FilterChain chain = (request, response) -> request.getInputStream().readAllBytes();
        filter.doFilter(req, res, chain);

        assertEquals(413, res.getStatus());
        assertTrue(res.getContentAsString().contains("PAYLOAD_TOO_LARGE"));
    }

    @Test
    void allowsPayloadWithinLimit() throws Exception {
        MockHttpServletRequest req = new MockHttpServletRequest("POST", "/api/v1/events");
        req.setContent("{\"ok\":true}".getBytes(StandardCharsets.UTF_8));
        MockHttpServletResponse res = new MockHttpServletResponse();

        FilterChain chain = (request, response) -> {
            byte[] read = request.getInputStream().readAllBytes();
            assertEquals("{\"ok\":true}", new String(read, StandardCharsets.UTF_8));
        };
        filter.doFilter(req, res, chain);
        assertEquals(200, res.getStatus());
    }
}
