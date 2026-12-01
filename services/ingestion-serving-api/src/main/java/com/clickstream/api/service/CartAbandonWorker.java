package com.clickstream.api.service;

import com.clickstream.api.config.AppProperties;
import com.clickstream.api.model.EventDocument;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

/**
 * Durable two-stage Cart Abandonment worker using ABANDON_EMIT_PENDING + lease + deterministic event_id.
 */
@Service
public class CartAbandonWorker {

    private final StringRedisTemplate redisTemplate;
    private final MongoTemplate mongoTemplate;
    private final ObjectMapper objectMapper;
    private final AppProperties properties;
    private final Clock clock;
    private final MeterRegistry meterRegistry;
    private final DefaultRedisScript<List> claimScript;
    private final DefaultRedisScript<Long> confirmScript;

    public CartAbandonWorker(
            StringRedisTemplate redisTemplate,
            MongoTemplate mongoTemplate,
            ObjectMapper objectMapper,
            AppProperties properties,
            Clock clock,
            MeterRegistry meterRegistry) {
        this.redisTemplate = redisTemplate;
        this.mongoTemplate = mongoTemplate;
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.clock = clock;
        this.meterRegistry = meterRegistry;

        this.claimScript = new DefaultRedisScript<>();
        this.claimScript.setLocation(new ClassPathResource("lua/claim_abandon_candidates.lua"));
        this.claimScript.setResultType(List.class);

        this.confirmScript = new DefaultRedisScript<>();
        this.confirmScript.setLocation(new ClassPathResource("lua/confirm_abandon_emitted.lua"));
        this.confirmScript.setResultType(Long.class);
    }

    @Scheduled(fixedDelayString = "${app.abandon.poll-interval-ms:15000}")
    public void scheduledPoll() {
        if (!properties.getAbandon().isWorkerEnabled()) {
            return;
        }
        pollAndEmit();
    }

    public int pollAndEmit() {
        long nowMs = Instant.now(clock).toEpochMilli();
        String p = properties.getRedis().getKeyPrefix();
        String pendingKey = p + "cart:abandon:pending";

        @SuppressWarnings("unchecked")
        List<Object> claimedRaw = redisTemplate.execute(
                claimScript,
                List.of(pendingKey),
                String.valueOf(nowMs),
                String.valueOf(properties.getAbandon().getLeaseDurationMs()),
                String.valueOf(properties.getAbandon().getBatchSize()),
                p
        );
        if (claimedRaw == null || claimedRaw.isEmpty()) {
            return 0;
        }

        int emitted = 0;
        for (Object entry : claimedRaw) {
            try {
                JsonNode snap = objectMapper.readTree(String.valueOf(entry));
                if (emitSingleAbandonment(snap, nowMs, p, pendingKey)) {
                    emitted++;
                }
            } catch (Exception ex) {
                // Leave ABANDON_EMIT_PENDING intact in Redis; lease expiry allows retry
                meterRegistry.counter("cart_abandon_emit_errors_total").increment();
            }
        }
        return emitted;
    }

    private boolean emitSingleAbandonment(JsonNode snap, long nowMs, String prefix, String pendingKey) throws Exception {
        String sessionId = snap.get("session_id").asText();
        String userId = snap.get("user_id").asText();
        int cartCycle = snap.get("cart_cycle").asInt(1);
        int itemCount = snap.get("item_count").asInt();
        long cartValueMinor = snap.get("cart_value_minor").asLong();
        long lastActivityMs = snap.get("last_activity_ts_ms").asLong(nowMs);
        long idleDurationSec = Math.max(0L, (nowMs - lastActivityMs) / 1000L);

        Map<String, JsonNode> itemsMap = objectMapper.readValue(
                snap.get("items_json").asText("{}"),
                new TypeReference<>() {}
        );
        List<Document> abandonedItems = new ArrayList<>();
        for (Map.Entry<String, JsonNode> item : itemsMap.entrySet()) {
            int qty = item.getValue().get("qty").asInt();
            long unitPriceMinor = item.getValue().get("unit_price_minor").asLong();
            if (qty >= 1) {
                abandonedItems.add(new Document("product_id", item.getKey())
                        .append("quantity", qty)
                        .append("unit_price", new Decimal128(BigDecimal.valueOf(unitPriceMinor, 2))));
            }
        }
        if (abandonedItems.isEmpty()) {
            return false;
        }

        String eventId = buildDeterministicAbandonEventId(sessionId, cartCycle);
        Instant nowInstant = Instant.ofEpochMilli(nowMs);

        Document payload = new Document()
                .append("abandoned_items", abandonedItems)
                .append("cart_value", new Decimal128(BigDecimal.valueOf(cartValueMinor, 2)))
                .append("item_count", itemCount)
                .append("idle_duration_sec", idleDurationSec)
                .append("cart_cycle", cartCycle)
                .append("abandon_reason", "INACTIVITY_TIMEOUT");

        EventDocument doc = new EventDocument();
        doc.setEventId(eventId);
        doc.setSchemaVersion("1.0");
        doc.setEventType("cart_abandon");
        doc.setSource("system_inferrer");
        doc.setUserId(userId);
        doc.setSessionId(sessionId);
        doc.setEventTimestamp(nowInstant);
        doc.setIngestedAt(nowInstant);
        doc.setPayload(payload);

        try {
            mongoTemplate.insert(doc);
            meterRegistry.counter("cart_abandon_emitted_total").increment();
        } catch (DuplicateKeyException dup) {
            // Already durably persisted before an earlier worker crash; proceed to confirm Redis state
        }

        String cartKey = prefix + "cart:active:" + sessionId;
        redisTemplate.execute(confirmScript, List.of(pendingKey, cartKey), sessionId, String.valueOf(cartCycle));
        return true;
    }

    public static String buildDeterministicAbandonEventId(String sessionId, int cartCycle) {
        String candidate = "evt_abandon_" + sessionId + "_c" + cartCycle;
        if (candidate.matches("^evt_[a-zA-Z0-9_-]{8,64}$")) {
            return candidate;
        }
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(sessionId.getBytes(StandardCharsets.UTF_8));
            String hex16 = HexFormat.of().formatHex(digest).substring(0, 16);
            return "evt_abandon_" + hex16 + "_c" + cartCycle;
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 unavailable", ex);
        }
    }
}
