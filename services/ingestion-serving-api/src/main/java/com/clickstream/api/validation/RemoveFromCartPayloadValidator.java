package com.clickstream.api.validation;

import com.clickstream.api.dto.EventType;
import com.clickstream.api.dto.IngestionResponses.FieldErrorDetail;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.List;
import org.bson.Document;
import org.springframework.stereotype.Component;

import static com.clickstream.api.validation.PayloadValidationHelper.*;

@Component
public class RemoveFromCartPayloadValidator implements EventPayloadValidator {

    @Override
    public EventType supportedType() {
        return EventType.REMOVE_FROM_CART;
    }

    @Override
    public Document validateAndToBson(JsonNode payload) {
        ensureObject(payload, supportedType().getWireValue());
        List<FieldErrorDetail> errors = new ArrayList<>();

        String productId = requireText(payload, "product_id", 128, errors);
        Integer quantity = requireIntMin(payload, "quantity", 1, errors);
        String reason = optionalText(payload, "reason", 200, errors);

        throwIfErrors(supportedType().getWireValue(), errors);

        Document doc = new Document("product_id", productId)
                .append("quantity", quantity);
        putIfNotNull(doc, "reason", reason);
        return doc;
    }
}
