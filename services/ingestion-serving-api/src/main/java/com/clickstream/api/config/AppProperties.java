package com.clickstream.api.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Strongly typed configuration properties for API security and ingestion bounds.
 */
@ConfigurationProperties(prefix = "app")
public class AppProperties {

    private Security security = new Security();
    private Ingestion ingestion = new Ingestion();
    private RedisProps redis = new RedisProps();
    private Abandon abandon = new Abandon();

    public Security getSecurity() {
        return security;
    }

    public void setSecurity(Security security) {
        this.security = security;
    }

    public Ingestion getIngestion() {
        return ingestion;
    }

    public void setIngestion(Ingestion ingestion) {
        this.ingestion = ingestion;
    }

    public RedisProps getRedis() {
        return redis;
    }

    public void setRedis(RedisProps redis) {
        this.redis = redis;
    }

    public Abandon getAbandon() {
        return abandon;
    }

    public void setAbandon(Abandon abandon) {
        this.abandon = abandon;
    }

    public static class Security {
        private boolean apiKeyEnabled = false;
        private String apiKey = "";
        private String apiKeyHeader = "X-API-Key";

        public boolean isApiKeyEnabled() {
            return apiKeyEnabled;
        }

        public void setApiKeyEnabled(boolean apiKeyEnabled) {
            this.apiKeyEnabled = apiKeyEnabled;
        }

        public String getApiKey() {
            return apiKey;
        }

        public void setApiKey(String apiKey) {
            this.apiKey = apiKey;
        }

        public String getApiKeyHeader() {
            return apiKeyHeader;
        }

        public void setApiKeyHeader(String apiKeyHeader) {
            this.apiKeyHeader = apiKeyHeader;
        }
    }

    public static class Ingestion {
        private int maxBatchSize = 500;
        private long maxBodyBytes = 2_097_152L;
        private long maxFutureSkewSeconds = 300L;
        private int connectTimeoutMs = 2000;
        private int socketTimeoutMs = 3000;
        private int serverSelectionTimeoutMs = 2000;

        public int getMaxBatchSize() {
            return maxBatchSize;
        }

        public void setMaxBatchSize(int maxBatchSize) {
            this.maxBatchSize = maxBatchSize;
        }

        public long getMaxBodyBytes() {
            return maxBodyBytes;
        }

        public void setMaxBodyBytes(long maxBodyBytes) {
            this.maxBodyBytes = maxBodyBytes;
        }

        public long getMaxFutureSkewSeconds() {
            return maxFutureSkewSeconds;
        }

        public void setMaxFutureSkewSeconds(long maxFutureSkewSeconds) {
            this.maxFutureSkewSeconds = maxFutureSkewSeconds;
        }

        public int getConnectTimeoutMs() {
            return connectTimeoutMs;
        }

        public void setConnectTimeoutMs(int connectTimeoutMs) {
            this.connectTimeoutMs = connectTimeoutMs;
        }

        public int getSocketTimeoutMs() {
            return socketTimeoutMs;
        }

        public void setSocketTimeoutMs(int socketTimeoutMs) {
            this.socketTimeoutMs = socketTimeoutMs;
        }

        public int getServerSelectionTimeoutMs() {
            return serverSelectionTimeoutMs;
        }

        public void setServerSelectionTimeoutMs(int serverSelectionTimeoutMs) {
            this.serverSelectionTimeoutMs = serverSelectionTimeoutMs;
        }
    }

    public static class RedisProps {
        private String keyPrefix = "";
        private long trendingCacheTtlSeconds = 10L;

        public String getKeyPrefix() {
            return keyPrefix;
        }

        public void setKeyPrefix(String keyPrefix) {
            this.keyPrefix = keyPrefix == null ? "" : keyPrefix;
        }

        public long getTrendingCacheTtlSeconds() {
            return trendingCacheTtlSeconds;
        }

        public void setTrendingCacheTtlSeconds(long trendingCacheTtlSeconds) {
            this.trendingCacheTtlSeconds = trendingCacheTtlSeconds;
        }
    }

    public static class Abandon {
        private boolean workerEnabled = false;
        private long pollIntervalMs = 15_000L;
        private long leaseDurationMs = 60_000L;
        private int batchSize = 100;

        public boolean isWorkerEnabled() {
            return workerEnabled;
        }

        public void setWorkerEnabled(boolean workerEnabled) {
            this.workerEnabled = workerEnabled;
        }

        public long getPollIntervalMs() {
            return pollIntervalMs;
        }

        public void setPollIntervalMs(long pollIntervalMs) {
            this.pollIntervalMs = pollIntervalMs;
        }

        public long getLeaseDurationMs() {
            return leaseDurationMs;
        }

        public void setLeaseDurationMs(long leaseDurationMs) {
            this.leaseDurationMs = leaseDurationMs;
        }

        public int getBatchSize() {
            return batchSize;
        }

        public void setBatchSize(int batchSize) {
            this.batchSize = batchSize;
        }
    }
}
