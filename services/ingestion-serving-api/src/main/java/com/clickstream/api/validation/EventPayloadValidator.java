package com.clickstream.api.validation;

import com.clickstream.api.dto.EventType;
import com.fasterxml.jackson.databind.JsonNode;
import org.bson.Document;

/**
 * Strategy interface for per-event-type payload validation and BSON normalization.
 */
public interface EventPayloadValidator {

    EventType supportedType();

    Document validateAndToBson(JsonNode payloadNode);
}
