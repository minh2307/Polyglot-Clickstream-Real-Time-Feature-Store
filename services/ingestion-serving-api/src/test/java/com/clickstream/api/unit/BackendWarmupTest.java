package com.clickstream.api.unit;

import com.clickstream.api.config.BackendWarmup;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.Mockito.*;

class BackendWarmupTest {
    @Test
    void warmsEnabledBackendsAndClosesRedisHandle() throws Exception {
        var mongo = mock(MongoTemplate.class);
        var redis = mock(StringRedisTemplate.class);
        var factory = mock(RedisConnectionFactory.class);
        var connection = mock(RedisConnection.class);
        when(redis.getConnectionFactory()).thenReturn(factory);
        when(factory.getConnection()).thenReturn(connection);
        new BackendWarmup().warmConnections(mongo, redis, true).run(null);
        verify(mongo).executeCommand(new Document("ping", 1));
        verify(connection).ping();
        verify(connection).close();
    }

    @Test
    void leavesDisabledRedisDisconnected() throws Exception {
        var mongo = mock(MongoTemplate.class);
        var redis = mock(StringRedisTemplate.class);
        new BackendWarmup().warmConnections(mongo, redis, false).run(null);
        verify(mongo).executeCommand(new Document("ping", 1));
        verifyNoInteractions(redis);
    }

    @Test
    void redisWarmupFailureDoesNotFailStartupAndClosesHandle() {
        var mongo = mock(MongoTemplate.class);
        var redis = mock(StringRedisTemplate.class);
        var factory = mock(RedisConnectionFactory.class);
        var connection = mock(RedisConnection.class);
        when(redis.getConnectionFactory()).thenReturn(factory);
        when(factory.getConnection()).thenReturn(connection);
        when(connection.ping()).thenThrow(new RedisConnectionFailureException("unavailable"));

        assertDoesNotThrow(() -> new BackendWarmup().warmConnections(mongo, redis, true).run(null));

        verify(mongo).executeCommand(new Document("ping", 1));
        verify(connection).close();
    }

    @Test
    void mongoWarmupFailureDoesNotPreventRedisWarmup() {
        var mongo = mock(MongoTemplate.class);
        var redis = mock(StringRedisTemplate.class);
        var factory = mock(RedisConnectionFactory.class);
        var connection = mock(RedisConnection.class);
        when(mongo.executeCommand(new Document("ping", 1)))
                .thenThrow(new DataAccessResourceFailureException("unavailable"));
        when(redis.getConnectionFactory()).thenReturn(factory);
        when(factory.getConnection()).thenReturn(connection);

        assertDoesNotThrow(() -> new BackendWarmup().warmConnections(mongo, redis, true).run(null));

        verify(connection).ping();
        verify(connection).close();
    }
}
