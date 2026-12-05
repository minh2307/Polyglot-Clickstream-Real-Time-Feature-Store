package com.clickstream.api.unit;

import com.clickstream.api.config.ExactTrendingRedis;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

class ExactTrendingRedisConfigTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withUserConfiguration(ExactTrendingRedis.class);

    @Test
    void doesNotRegisterSecondaryRedisWhenExactModeDisabledEvenIfHostSet() {
        runner.withPropertyValues(
                "app.streaming.exact-enabled=false",
                "app.streaming.redis-host=streaming-redis"
        ).run(ctx -> assertThat(ctx).doesNotHaveBean(ExactTrendingRedis.class));
    }

    @Test
    void doesNotRegisterSecondaryRedisWhenHostIsBlank() {
        runner.withPropertyValues(
                "app.streaming.exact-enabled=true",
                "app.streaming.redis-host=   "
        ).run(ctx -> assertThat(ctx).doesNotHaveBean(ExactTrendingRedis.class));
    }

    @Test
    void registersSecondaryRedisOnlyWhenEnabledAndHostConfigured() {
        runner.withPropertyValues(
                "app.streaming.exact-enabled=true",
                "app.streaming.redis-host=127.0.0.1",
                "app.streaming.redis-port=6379"
        ).run(ctx -> assertThat(ctx).hasSingleBean(ExactTrendingRedis.class));
    }
}
