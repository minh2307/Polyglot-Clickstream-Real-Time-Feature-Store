package com.clickstream.api.config;

import jakarta.annotation.PreDestroy;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Lazy;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

@Component
@Lazy
@ConditionalOnProperty("app.streaming.redis-host")
public class ExactTrendingRedis {
    private final LettuceConnectionFactory connection;
    private final StringRedisTemplate redis;

    public ExactTrendingRedis(@Value("${app.streaming.redis-host}") String host,
                               @Value("${app.streaming.redis-port:6379}") int port) {
        connection = new LettuceConnectionFactory(new RedisStandaloneConfiguration(host, port),
                LettuceClientConfiguration.builder().commandTimeout(Duration.ofSeconds(2)).build());
        connection.afterPropertiesSet();
        redis = new StringRedisTemplate(connection);
    }

    public StringRedisTemplate template() {
        return redis;
    }

    @PreDestroy
    public void close() {
        connection.destroy();
    }
}
