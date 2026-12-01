package com.clickstream.api.dto;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;
import java.util.Arrays;

/**
 * Valid event sources defined by SRS v1.2.
 */
public enum EventSource {
    WEB_CLIENT("web_client", true),
    MOBILE_CLIENT("mobile_client", true),
    SIMULATOR("simulator", true),
    SYSTEM_INFERRER("system_inferrer", false);

    private final String wireValue;
    private final boolean publicApiAllowed;

    EventSource(String wireValue, boolean publicApiAllowed) {
        this.wireValue = wireValue;
        this.publicApiAllowed = publicApiAllowed;
    }

    @JsonValue
    public String getWireValue() {
        return wireValue;
    }

    public boolean isPublicApiAllowed() {
        return publicApiAllowed;
    }

    @JsonCreator
    public static EventSource fromValue(String raw) {
        if (raw == null) {
            return null;
        }
        return Arrays.stream(values())
                .filter(src -> src.wireValue.equals(raw))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Unsupported source: " + raw));
    }
}
