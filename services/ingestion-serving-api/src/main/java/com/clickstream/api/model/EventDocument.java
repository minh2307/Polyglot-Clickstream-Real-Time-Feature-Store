package com.clickstream.api.model;

import java.time.Instant;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Field;

/**
 * MongoDB document entity mapped to the 'events' collection.
 */
@org.springframework.data.mongodb.core.mapping.Document(collection = "events")
public class EventDocument {

    @Id
    private ObjectId id;

    @Field("event_id")
    private String eventId;

    @Field("schema_version")
    private String schemaVersion;

    @Field("event_type")
    private String eventType;

    private String source;

    @Field("user_id")
    private String userId;

    @Field("session_id")
    private String sessionId;

    @Field("event_timestamp")
    private Instant eventTimestamp;

    @Field("ingested_at")
    private Instant ingestedAt;

    @Field("trace_id")
    private String traceId;

    private Document payload;

    private Document context;

    public ObjectId getId() {
        return id;
    }

    public void setId(ObjectId id) {
        this.id = id;
    }

    public String getEventId() {
        return eventId;
    }

    public void setEventId(String eventId) {
        this.eventId = eventId;
    }

    public String getSchemaVersion() {
        return schemaVersion;
    }

    public void setSchemaVersion(String schemaVersion) {
        this.schemaVersion = schemaVersion;
    }

    public String getEventType() {
        return eventType;
    }

    public void setEventType(String eventType) {
        this.eventType = eventType;
    }

    public String getSource() {
        return source;
    }

    public void setSource(String source) {
        this.source = source;
    }

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public String getSessionId() {
        return sessionId;
    }

    public void setSessionId(String sessionId) {
        this.sessionId = sessionId;
    }

    public Instant getEventTimestamp() {
        return eventTimestamp;
    }

    public void setEventTimestamp(Instant eventTimestamp) {
        this.eventTimestamp = eventTimestamp;
    }

    public Instant getIngestedAt() {
        return ingestedAt;
    }

    public void setIngestedAt(Instant ingestedAt) {
        this.ingestedAt = ingestedAt;
    }

    public String getTraceId() {
        return traceId;
    }

    public void setTraceId(String traceId) {
        this.traceId = traceId;
    }

    public Document getPayload() {
        return payload;
    }

    public void setPayload(Document payload) {
        this.payload = payload;
    }

    public Document getContext() {
        return context;
    }

    public void setContext(Document context) {
        this.context = context;
    }
}
