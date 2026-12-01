package com.clickstream.api.dto;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;
import java.util.Arrays;

/**
 * Canonical clickstream event types defined by SRS v1.2.
 */
public enum EventType {
    PRODUCT_VIEW("product_view", true),
    SEARCH_QUERY("search_query", true),
    FILTER_APPLIED("filter_applied", true),
    ADD_TO_CART("add_to_cart", true),
    REMOVE_FROM_CART("remove_from_cart", true),
    CHECKOUT_STARTED("checkout_started", true),
    CHECKOUT_COMPLETED("checkout_completed", true),
    CART_ABANDON("cart_abandon", false);

    private final String wireValue;
    private final boolean clientAllowed;

    EventType(String wireValue, boolean clientAllowed) {
        this.wireValue = wireValue;
        this.clientAllowed = clientAllowed;
    }

    @JsonValue
    public String getWireValue() {
        return wireValue;
    }

    public boolean isClientAllowed() {
        return clientAllowed;
    }

    @JsonCreator
    public static EventType fromValue(String raw) {
        if (raw == null) {
            return null;
        }
        return Arrays.stream(values())
                .filter(type -> type.wireValue.equals(raw))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Unsupported event_type: " + raw));
    }
}
