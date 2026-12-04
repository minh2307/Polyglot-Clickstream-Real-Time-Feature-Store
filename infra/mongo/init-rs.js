// Phase 1 Checkpoint 2 (P1-T5): Idempotent MongoDB schema, indexes, and foundation collections.
// Safe to run repeatedly on any target database on rs0 PRIMARY without destroying existing data.

const hello = db.hello();
if (hello.isWritablePrimary !== true) {
  throw new Error("Expected writable PRIMARY before running init-rs.js");
}

const status = rs.status();
if (status.ok !== 1 || status.set !== "rs0") {
  throw new Error("Expected replica set rs0 to be active");
}

function ensureCollection(name, options) {
  const existing = db.getCollectionInfos({ name });
  if (existing.length === 0) {
    db.createCollection(name, options || {});
    print(`[init-rs.js] Created collection '${name}'.`);
  } else if (options && options.validator) {
    const result = db.runCommand({
      collMod: name,
      validator: options.validator,
      validationLevel: options.validationLevel || "strict",
      validationAction: options.validationAction || "error"
    });
    if (result.ok !== 1) {
      throw new Error(`Cannot update validation on '${name}': ${result.errmsg}`);
    }
    print(`[init-rs.js] Updated validator on existing collection '${name}'.`);
  } else {
    print(`[init-rs.js] Collection '${name}' already exists.`);
  }
}

const itemMoneySchema = {
  bsonType: "object",
  required: ["product_id", "quantity", "unit_price"],
  properties: {
    product_id: { bsonType: "string", minLength: 1, maxLength: 128 },
    quantity: { bsonType: ["int", "long"], minimum: 1 },
    unit_price: { bsonType: "decimal", minimum: NumberDecimal("0") }
  }
};

const eventsValidator = {
  $jsonSchema: {
    bsonType: "object",
    required: [
      "event_id",
      "schema_version",
      "event_type",
      "source",
      "user_id",
      "session_id",
      "event_timestamp",
      "ingested_at",
      "payload"
    ],
    additionalProperties: false,
    properties: {
      _id: { bsonType: "objectId" },
      event_id: {
        bsonType: "string",
        pattern: "^evt_[a-zA-Z0-9_-]{8,64}$"
      },
      schema_version: {
        bsonType: "string",
        pattern: "^[0-9]+\\.[0-9]+$"
      },
      event_type: {
        bsonType: "string",
        enum: [
          "product_view",
          "search_query",
          "filter_applied",
          "add_to_cart",
          "remove_from_cart",
          "checkout_started",
          "checkout_completed",
          "cart_abandon"
        ]
      },
      source: {
        bsonType: "string",
        enum: ["web_client", "mobile_client", "simulator", "system_inferrer"]
      },
      user_id: { bsonType: "string", minLength: 1, maxLength: 128 },
      session_id: { bsonType: "string", minLength: 1, maxLength: 128 },
      event_timestamp: { bsonType: "date" },
      ingested_at: { bsonType: "date" },
      trace_id: { bsonType: "string", pattern: "^[a-fA-F0-9]{32}$" },
      expires_at: { bsonType: "date" },
      payload: {
        bsonType: "object",
        properties: {
          price: { bsonType: "decimal", minimum: NumberDecimal("0") },
          unit_price: { bsonType: "decimal", minimum: NumberDecimal("0") },
          cart_value: { bsonType: "decimal", minimum: NumberDecimal("0") },
          total_amount: { bsonType: "decimal", minimum: NumberDecimal("0") },
          quantity: { bsonType: ["int", "long"], minimum: 1 },
          item_count: { bsonType: ["int", "long"], minimum: 1 },
          result_count: { bsonType: ["int", "long"], minimum: 0 },
          idle_duration_sec: { bsonType: ["int", "long"], minimum: 0 },
          cart_cycle: { bsonType: ["int", "long"], minimum: 1 },
          items: { bsonType: "array", items: itemMoneySchema },
          abandoned_items: { bsonType: "array", items: itemMoneySchema }
        }
      },
      context: { bsonType: "object" }
    }
  }
};

// 1. events collection + validator + 6 indexes
ensureCollection("events", {
  validator: eventsValidator,
  validationLevel: "strict",
  validationAction: "error"
});

db.events.createIndex({ event_id: 1 }, { unique: true, name: "uq_events_event_id" });
db.events.createIndex({ user_id: 1, event_timestamp: -1 }, { name: "idx_events_user_ts" });
db.events.createIndex({ event_type: 1, event_timestamp: -1 }, { name: "idx_events_type_ts" });
db.events.createIndex({ session_id: 1, event_timestamp: 1 }, { name: "idx_events_session_ts" });
db.events.createIndex({ ingested_at: -1 }, { name: "idx_events_ingested_at" });
db.events.createIndex(
  { expires_at: 1 },
  {
    expireAfterSeconds: 0,
    partialFilterExpression: { expires_at: { $type: "date" } },
    name: "ttl_events_expires_at"
  }
);

// 2. Foundation collections for Phase 2+
ensureCollection("cdc_checkpoints");

ensureCollection("bronze_archive_watermarks");
db.bronze_archive_watermarks.createIndex(
  { batch_seq: 1 },
  { unique: true, name: "uq_bronze_batch_seq" }
);
db.bronze_archive_watermarks.createIndex(
  { retention_marked: 1, batch_seq: 1 },
  { name: "idx_bronze_retention_seq" }
);

ensureCollection("retention_gate_state");
db.retention_gate_state.updateOne(
  { _id: "default" },
  {
    $setOnInsert: {
      _id: "default",
      last_contiguous_seq: NumberLong("0"),
      last_contiguous_end_cluster_time: null,
      last_safe_cutoff_ingested_at: null,
      updated_at: new Date()
    }
  },
  { upsert: true }
);

ensureCollection("dead_letter_events");
db.dead_letter_events.createIndex(
  { status: 1, consumer_name: 1, failed_at: -1 },
  { name: "idx_dlq_status_consumer_failed" }
);

print(`[init-rs.js] Successfully verified schema and indexes on '${db.getName()}'.`);
