package com.clickstream.api.unit;

import com.clickstream.api.config.AppProperties;
import com.clickstream.api.controller.OnlineFeatureController;
import com.clickstream.api.exception.GlobalExceptionHandler;
import com.clickstream.api.service.OnlineFeatureService;
import java.time.Clock;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@ExtendWith(OutputCaptureExtension.class)
class ApiErrorMvcTest {

    private final OnlineFeatureService service = mock(OnlineFeatureService.class);
    private final GlobalExceptionHandler handler = new GlobalExceptionHandler(Clock.systemUTC(), new AppProperties());
    private final MockMvc mvc = MockMvcBuilders.standaloneSetup(new OnlineFeatureController(service))
            .setControllerAdvice(handler).build();

    @Test
    void absentMvcRouteReturnsNotFound() throws Exception {
        mvc.perform(get("/api/v1/users/unknown/features"))
                .andExpect(status().isNotFound()).andExpect(jsonPath("$.error_code").value("NOT_FOUND"));
    }

    @Test
    void absentStaticResourceReturnsNotFound() throws Exception {
        doAnswer(call -> {
            throw new org.springframework.web.servlet.resource.NoResourceFoundException(
                    org.springframework.http.HttpMethod.GET, "not-present");
        }).when(service).getTrendingProducts("1h", 10);
        mvc.perform(get("/api/v1/trending/products"))
                .andExpect(status().isNotFound()).andExpect(jsonPath("$.error_code").value("NOT_FOUND"));
    }

    @Test
    void wrongMethodPreservesAllowHeader() throws Exception {
        mvc.perform(post("/api/v1/trending/products"))
                .andExpect(status().isMethodNotAllowed()).andExpect(header().string("Allow", "GET"))
                .andExpect(jsonPath("$.error_code").value("METHOD_NOT_ALLOWED"));
    }

    @Test
    void invalidInstantAndIntegerReturnBadRequest() throws Exception {
        mvc.perform(get("/api/v1/features/users/u1").param("as_of", "bad"))
                .andExpect(status().isBadRequest()).andExpect(jsonPath("$.error_code").value("VALIDATION_ERROR"));
        mvc.perform(get("/api/v1/trending/products").param("limit", "bad"))
                .andExpect(status().isBadRequest()).andExpect(jsonPath("$.error_code").value("VALIDATION_ERROR"));
    }

    @Test
    void unexpectedExceptionIsSanitizedAndLogged(CapturedOutput output) throws Exception {
        when(service.getTrendingProducts("1h", 10)).thenThrow(new IllegalStateException("secret diagnosis"));
        mvc.perform(get("/api/v1/trending/products")).andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.error_code").value("INTERNAL_ERROR"))
                .andExpect(jsonPath("$.message").value("Unexpected internal error"));
        assertThat(output.getAll()).contains("traceId=", "IllegalStateException: secret diagnosis", "ApiErrorMvcTest");
    }
}
