package com.clickstream.api.config;

import com.fasterxml.jackson.core.util.JsonRecyclerPools;
import org.springframework.boot.autoconfigure.jackson.Jackson2ObjectMapperBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class JacksonConfig {
    @Bean
    public Jackson2ObjectMapperBuilderCustomizer sharedJsonBuffers() {
        // Request virtual threads are short-lived, so thread-local buffers rarely get reused.
        return builder -> builder.postConfigurer(mapper ->
                mapper.getFactory().setRecyclerPool(JsonRecyclerPools.newBoundedPool(100)));
    }
}
