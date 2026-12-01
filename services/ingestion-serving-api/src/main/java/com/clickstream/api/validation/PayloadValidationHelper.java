package com.clickstream.api.validation;

import com.clickstream.api.dto.IngestionResponses.FieldErrorDetail;
import com.clickstream.api.exception.EventValidationException;
import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import org.bson.Document;
import org.bson.types.Decimal128;

/**
 * Shared validation and BSON normalization helpers for event payloads.
 */
public final class PayloadValidationHelper {

    private PayloadValidationHelper() {}

    public static void ensureObject(JsonNode node, String contextName) {
        if (node == null || !node.isObject()) {
            throw new EventValidationException(
                    "VALIDATION_ERROR",
                    "Payload for " + contextName + " must be a JSON object",
                    List.of(new FieldErrorDetail("payload", "must be a JSON object"))
            );
        }
    }

    public static String requireText(
            JsonNode parent,
            String field,
            int maxLength,
            List<FieldErrorDetail> errors) {
        JsonNode node = parent.get(field);
        if (node == null || node.isNull() || !node.isTextual() || node.asText().isBlank()) {
            errors.add(new FieldErrorDetail("payload." + field, "must be a non-blank string"));
            return null;
        }
        String value = node.asText().trim();
        if (value.length() > maxLength) {
            errors.add(new FieldErrorDetail("payload." + field, "must be at most " + maxLength + " characters"));
            return null;
        }
        return value;
    }

    public static String optionalText(
            JsonNode parent,
            String field,
            int maxLength,
            List<FieldErrorDetail> errors) {
        JsonNode node = parent.get(field);
        if (node == null || node.isNull()) {
            return null;
        }
        if (!node.isTextual()) {
            errors.add(new FieldErrorDetail("payload." + field, "must be a string"));
            return null;
        }
        String value = node.asText().trim();
        if (value.isEmpty()) {
            return null;
        }
        if (value.length() > maxLength) {
            errors.add(new FieldErrorDetail("payload." + field, "must be at most " + maxLength + " characters"));
            return null;
        }
        return value;
    }

    public static Integer requireIntMin(
            JsonNode parent,
            String field,
            int minValue,
            List<FieldErrorDetail> errors) {
        JsonNode node = parent.get(field);
        if (node == null || node.isNull() || !node.isIntegralNumber()) {
            errors.add(new FieldErrorDetail("payload." + field, "must be an integer >= " + minValue));
            return null;
        }
        long raw = node.asLong();
        if (raw < minValue || raw > Integer.MAX_VALUE) {
            errors.add(new FieldErrorDetail("payload." + field, "must be an integer >= " + minValue));
            return null;
        }
        return (int) raw;
    }

    public static Integer optionalIntMin(
            JsonNode parent,
            String field,
            int minValue,
            List<FieldErrorDetail> errors) {
        JsonNode node = parent.get(field);
        if (node == null || node.isNull()) {
            return null;
        }
        return requireIntMin(parent, field, minValue, errors);
    }

    public static Decimal128 requireMoney(
            JsonNode parent,
            String field,
            String pathPrefix,
            List<FieldErrorDetail> errors) {
        JsonNode node = parent.get(field);
        if (node == null || node.isNull() || !node.isNumber()) {
            errors.add(new FieldErrorDetail(pathPrefix + field, "must be a non-negative decimal"));
            return null;
        }
        BigDecimal bd;
        try {
            bd = node.decimalValue();
        } catch (NumberFormatException ex) {
            errors.add(new FieldErrorDetail(pathPrefix + field, "invalid decimal value"));
            return null;
        }
        if (bd.compareTo(BigDecimal.ZERO) < 0) {
            errors.add(new FieldErrorDetail(pathPrefix + field, "must be >= 0"));
            return null;
        }
        BigDecimal normalized = bd.stripTrailingZeros();
        if (normalized.scale() > 2) {
            errors.add(new FieldErrorDetail(pathPrefix + field, "scale must be <= 2 decimal places"));
            return null;
        }
        try {
            return new Decimal128(bd);
        } catch (NumberFormatException | ArithmeticException ex) {
            errors.add(new FieldErrorDetail(pathPrefix + field, "value exceeds Decimal128 precision/range"));
            return null;
        }
    }

    public static List<Document> requireCheckoutItems(
            JsonNode payload,
            List<FieldErrorDetail> errors) {
        JsonNode itemsNode = payload.get("items");
        if (itemsNode == null || !itemsNode.isArray() || itemsNode.isEmpty()) {
            errors.add(new FieldErrorDetail("payload.items", "must be a non-empty array"));
            return List.of();
        }
        List<Document> items = new ArrayList<>(itemsNode.size());
        for (int i = 0; i < itemsNode.size(); i++) {
            JsonNode itemNode = itemsNode.get(i);
            String prefix = "payload.items[" + i + "].";
            if (itemNode == null || !itemNode.isObject()) {
                errors.add(new FieldErrorDetail("payload.items[" + i + "]", "must be an object"));
                continue;
            }
            JsonNode pidNode = itemNode.get("product_id");
            String productId = (pidNode != null && pidNode.isTextual() && !pidNode.asText().isBlank())
                    ? pidNode.asText().trim() : null;
            if (productId == null || productId.length() > 128) {
                errors.add(new FieldErrorDetail(prefix + "product_id", "must be a non-blank string"));
            }
            JsonNode qtyNode = itemNode.get("quantity");
            Integer qty = null;
            if (qtyNode != null && qtyNode.isIntegralNumber() && qtyNode.asLong() >= 1 && qtyNode.asLong() <= Integer.MAX_VALUE) {
                qty = (int) qtyNode.asLong();
            } else {
                errors.add(new FieldErrorDetail(prefix + "quantity", "must be an integer >= 1"));
            }
            Decimal128 unitPrice = requireMoney(itemNode, "unit_price", prefix, errors);
            if (productId != null && qty != null && unitPrice != null) {
                items.add(new Document("product_id", productId)
                        .append("quantity", qty)
                        .append("unit_price", unitPrice));
            }
        }
        return items;
    }

    public static void throwIfErrors(String eventTypeWire, List<FieldErrorDetail> errors) {
        if (!errors.isEmpty()) {
            throw new EventValidationException(
                    "VALIDATION_ERROR",
                    "Invalid payload for event_type '" + eventTypeWire + "'",
                    errors
            );
        }
    }

    public static void putIfNotNull(Document doc, String key, Object value) {
        if (value != null) {
            doc.append(key, value);
        }
    }
}
