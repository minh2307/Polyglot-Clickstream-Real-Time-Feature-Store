package com.clickstream.api.unit;

import com.clickstream.api.filter.TraceFilter;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.MDC;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import static org.assertj.core.api.Assertions.assertThat;

class TraceFilterTest {
    @Test
    void echoesValidTraceAndRestoresMdc() throws Exception {
        var request = new MockHttpServletRequest("POST", "/api/v1/events");
        request.addHeader(TraceFilter.HEADER, "0123456789abcdef0123456789ABCDEF");
        var response = new MockHttpServletResponse();
        new TraceFilter("").doFilter(request, response, (req, res) ->
                assertThat(MDC.get(TraceFilter.TRACE_KEY)).isEqualTo("0123456789abcdef0123456789abcdef"));
        assertThat(response.getHeader(TraceFilter.HEADER)).isEqualTo("0123456789abcdef0123456789abcdef");
        assertThat(MDC.get(TraceFilter.TRACE_KEY)).isNull();
    }

    @Test
    void generatesTraceAndOnlyGatesFeatureReads(@TempDir Path temp) throws Exception {
        Path rebuilding = Files.createFile(temp.resolve("rebuilding"));
        var filter = new TraceFilter(rebuilding.toString());
        for (String path : new String[]{"/actuator/health/readiness", "/api/v1/features/users/u1"}) {
            var request = new MockHttpServletRequest("GET", path);
            request.addHeader(TraceFilter.HEADER, "untrusted");
            var response = new MockHttpServletResponse();
            filter.doFilter(request, response, (req, res) -> { throw new AssertionError("Read passed gate"); });
            assertThat(response.getStatus()).isEqualTo(503);
            assertThat(response.getHeader(TraceFilter.HEADER)).matches("[a-f0-9]{32}");
            assertThat(response.getContentAsString()).contains(response.getHeader(TraceFilter.HEADER));
        }
        var request = new MockHttpServletRequest("GET", "/actuator/health");
        var response = new MockHttpServletResponse();
        filter.doFilter(request, response, (req, res) -> {});
        assertThat(response.getStatus()).isEqualTo(200);
    }

    @Test
    void replacesMalformedTraceHeadersWithoutEchoingSecrets() throws Exception {
        var filter = new TraceFilter("");
        for (String supplied : new String[]{"0".repeat(32), "a".repeat(31), "a".repeat(33),
                "a".repeat(31) + "\n", "secret-api-key"}) {
            var request = new MockHttpServletRequest("GET", "/actuator/health");
            request.addHeader(TraceFilter.HEADER, supplied);
            request.addHeader("X-API-Key", "secret-api-key");
            var response = new MockHttpServletResponse();
            filter.doFilter(request, response, (req, res) -> {});
            assertThat(response.getHeader(TraceFilter.HEADER)).matches("[a-f0-9]{32}").isNotEqualTo(supplied);
            assertThat(response.getContentAsString()).doesNotContain("secret-api-key");
            assertThat(MDC.get(TraceFilter.TRACE_KEY)).isNull();
        }
    }
}
