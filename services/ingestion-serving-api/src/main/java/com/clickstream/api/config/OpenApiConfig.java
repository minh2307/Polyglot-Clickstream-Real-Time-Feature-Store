package com.clickstream.api.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * OpenAPI specification metadata for Swagger UI.
 */
@Configuration
public class OpenApiConfig {

    @Bean
    public OpenAPI clickstreamOpenApi() {
        return new OpenAPI()
                .info(new Info()
                        .title("Polyglot Clickstream & Real-Time Feature Store API")
                        .version("1.2.0")
                        .description("Event Ingestion and Online Feature Serving API (Phase 1 Ingestion Foundation)"));
    }
}
