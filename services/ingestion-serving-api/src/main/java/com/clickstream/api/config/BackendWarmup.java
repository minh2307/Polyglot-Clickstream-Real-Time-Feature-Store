package com.clickstream.api.config;

import org.bson.Document;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataAccessException;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;

@Configuration
public class BackendWarmup {
    private static final Logger log = LoggerFactory.getLogger(BackendWarmup.class);

    @Bean
    public ApplicationRunner warmConnections(MongoTemplate mongo, StringRedisTemplate redis,
                                              @Value("${app.redis.enabled:false}") boolean redisEnabled) {
        return args -> {
            try {
                mongo.executeCommand(new Document("ping", 1));
            } catch (DataAccessException err) {
                log.warn("event=backend_warmup_failed backend=mongodb cause={}", err.getClass().getSimpleName());
            }
            if (redisEnabled) {
                try (var connection = redis.getConnectionFactory().getConnection()) {
                    connection.ping();
                } catch (DataAccessException err) {
                    log.warn("event=backend_warmup_failed backend=redis cause={}", err.getClass().getSimpleName());
                }
            }
        };
    }
}
