package com.clickstream.api.integration;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.CreateCollectionOptions;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.ValidationAction;
import com.mongodb.client.model.ValidationLevel;
import com.mongodb.client.model.ValidationOptions;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Shared helper for resolving Replica Set URIs (TEST_MONGO_URI or Testcontainers),
 * verifying PRIMARY/Change Streams, and initializing strict schema + indexes per test database.
 */
public final class TestMongoSchemaSupport {

    private static final String EXTERNAL_TEST_URI = System.getenv("TEST_MONGO_URI");
    private static final Map<String, MongoDBContainer> STARTED_CONTAINERS = new ConcurrentHashMap<>();

    private TestMongoSchemaSupport() {}

    public static String resolveAndInit(String dbName) {
        String uri;
        if (EXTERNAL_TEST_URI != null && !EXTERNAL_TEST_URI.isBlank()) {
            uri = replaceDbInUri(EXTERNAL_TEST_URI, dbName);
        } else {
            MongoDBContainer container = STARTED_CONTAINERS.computeIfAbsent(dbName, key -> {
                MongoDBContainer c = new MongoDBContainer(DockerImageName.parse("mongo:7"));
                c.start();
                return c;
            });
            uri = container.getReplicaSetUrl(dbName);
        }
        verifyReplicaSetAndInitSchema(uri, dbName);
        return uri;
    }

    public static void cleanup(String mongoUri, String dbName) {
        if (mongoUri != null && !mongoUri.isBlank()) {
            try (MongoClient client = MongoClients.create(mongoUri)) {
                client.getDatabase(dbName).drop();
            }
        }
        MongoDBContainer container = STARTED_CONTAINERS.remove(dbName);
        if (container != null) {
            container.stop();
        }
    }

    public static String replaceDbInUri(String uri, String dbName) {
        int schemeEnd = "mongodb://".length();
        int slashIdx = uri.indexOf('/', schemeEnd);
        int queryIdx = uri.indexOf('?', slashIdx >= 0 ? slashIdx : schemeEnd);
        String prefix = uri.substring(0, slashIdx >= 0 ? slashIdx : uri.length());
        String query = queryIdx >= 0 ? uri.substring(queryIdx) : "";
        return prefix + "/" + dbName + query;
    }

    public static void verifyReplicaSetAndInitSchema(String mongoUri, String dbName) {
        try (MongoClient client = MongoClients.create(mongoUri)) {
            Document rsStatus = client.getDatabase("admin").runCommand(new Document("replSetGetStatus", 1));
            assertEquals(1.0, ((Number) rsStatus.get("ok")).doubleValue(), "replSetGetStatus ok must be 1");

            @SuppressWarnings("unchecked")
            List<Document> members = (List<Document>) rsStatus.get("members");
            assertTrue(members != null && !members.isEmpty(), "Replica set must have at least 1 member");
            assertEquals("PRIMARY", members.get(0).getString("stateStr"), "Replica set member must be PRIMARY");

            MongoDatabase db = client.getDatabase(dbName);
            db.drop();

            Document itemMoneySchema = new Document("bsonType", "object")
                    .append("required", List.of("product_id", "quantity", "unit_price"))
                    .append("properties", new Document()
                            .append("product_id", new Document("bsonType", "string").append("minLength", 1).append("maxLength", 128))
                            .append("quantity", new Document("bsonType", List.of("int", "long")).append("minimum", 1))
                            .append("unit_price", new Document("bsonType", "decimal").append("minimum", Decimal128.parse("0"))));

            Document eventsValidator = new Document("$jsonSchema", new Document()
                    .append("bsonType", "object")
                    .append("required", List.of("event_id", "schema_version", "event_type", "source",
                            "user_id", "session_id", "event_timestamp", "ingested_at", "payload"))
                    .append("additionalProperties", false)
                    .append("properties", new Document()
                            .append("_id", new Document("bsonType", "objectId"))
                            .append("event_id", new Document("bsonType", "string").append("pattern", "^evt_[a-zA-Z0-9_-]{8,64}$"))
                            .append("schema_version", new Document("bsonType", "string").append("pattern", "^[0-9]+\\.[0-9]+$"))
                            .append("event_type", new Document("bsonType", "string").append("enum", List.of(
                                    "product_view", "search_query", "filter_applied", "add_to_cart",
                                    "remove_from_cart", "checkout_started", "checkout_completed", "cart_abandon")))
                            .append("source", new Document("bsonType", "string").append("enum", List.of(
                                    "web_client", "mobile_client", "simulator", "system_inferrer")))
                            .append("user_id", new Document("bsonType", "string").append("minLength", 1).append("maxLength", 128))
                            .append("session_id", new Document("bsonType", "string").append("minLength", 1).append("maxLength", 128))
                            .append("event_timestamp", new Document("bsonType", "date"))
                            .append("ingested_at", new Document("bsonType", "date"))
                        .append("trace_id", new Document("bsonType", "string").append("pattern", "^[a-fA-F0-9]{32}$"))
                            .append("expires_at", new Document("bsonType", "date"))
                            .append("payload", new Document("bsonType", "object").append("properties", new Document()
                                    .append("price", new Document("bsonType", "decimal").append("minimum", Decimal128.parse("0")))
                                    .append("unit_price", new Document("bsonType", "decimal").append("minimum", Decimal128.parse("0")))
                                    .append("cart_value", new Document("bsonType", "decimal").append("minimum", Decimal128.parse("0")))
                                    .append("total_amount", new Document("bsonType", "decimal").append("minimum", Decimal128.parse("0")))
                                    .append("quantity", new Document("bsonType", List.of("int", "long")).append("minimum", 1))
                                    .append("item_count", new Document("bsonType", List.of("int", "long")).append("minimum", 1))
                                    .append("result_count", new Document("bsonType", List.of("int", "long")).append("minimum", 0))
                                    .append("idle_duration_sec", new Document("bsonType", List.of("int", "long")).append("minimum", 0))
                                    .append("cart_cycle", new Document("bsonType", List.of("int", "long")).append("minimum", 1))
                                    .append("items", new Document("bsonType", "array").append("items", itemMoneySchema))
                                    .append("abandoned_items", new Document("bsonType", "array").append("items", itemMoneySchema))))
                            .append("context", new Document("bsonType", "object"))));

            db.createCollection("events", new CreateCollectionOptions()
                    .validationOptions(new ValidationOptions()
                            .validator(eventsValidator)
                            .validationLevel(ValidationLevel.STRICT)
                            .validationAction(ValidationAction.ERROR)));

            MongoCollection<Document> events = db.getCollection("events");
            events.createIndex(Indexes.ascending("event_id"), new IndexOptions().unique(true).name("uq_events_event_id"));
            events.createIndex(Indexes.compoundIndex(Indexes.ascending("user_id"), Indexes.descending("event_timestamp")),
                    new IndexOptions().name("idx_events_user_ts"));
            events.createIndex(Indexes.compoundIndex(Indexes.ascending("event_type"), Indexes.descending("event_timestamp")),
                    new IndexOptions().name("idx_events_type_ts"));
            events.createIndex(Indexes.compoundIndex(Indexes.ascending("session_id"), Indexes.ascending("event_timestamp")),
                    new IndexOptions().name("idx_events_session_ts"));
            events.createIndex(Indexes.descending("ingested_at"), new IndexOptions().name("idx_events_ingested_at"));
            events.createIndex(Indexes.ascending("expires_at"), new IndexOptions()
                    .expireAfter(0L, TimeUnit.SECONDS)
                    .partialFilterExpression(Filters.type("expires_at", "date"))
                    .name("ttl_events_expires_at"));

            // Verify Change Stream cursor opens cleanly on Replica Set
            try (var cursor = events.watch().cursor()) {
                cursor.tryNext();
            }
        }
    }
}
