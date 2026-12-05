package com.clickstream.api.config;

import jakarta.annotation.PreDestroy;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Lazy;
import org.springframework.core.env.Environment;
import org.springframework.core.type.AnnotatedTypeMetadata;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

/**
 * Secondary Redis client for streaming-v2 exact event-time trending, activated only when
 * {@code app.streaming.exact-enabled=true} and {@code app.streaming.redis-host} is non-blank.
 */
@Component
@Lazy
@Conditional(ExactTrendingRedis.EnabledCondition.class)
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

    public static final class EnabledCondition implements Condition {
        @Override
        public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
            Environment env = context.getEnvironment();
            boolean exactEnabled = env.getProperty("app.streaming.exact-enabled", Boolean.class, Boolean.FALSE);
            String host = env.getProperty("app.streaming.redis-host", "");
            return exactEnabled && StringUtils.hasText(host);
        }
    }
}
