package com.clickstream.api.validation;

import com.clickstream.api.dto.EventType;
import com.clickstream.api.dto.IngestionResponses.FieldErrorDetail;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.List;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.springframework.stereotype.Component;

import static com.clickstream.api.validation.PayloadValidationHelper.*;

@Component
public class AddToCartPayloadValidator implements EventPayloadValidator {

    @Override
    public EventType supportedType() {
        return EventType.ADD_TO_CART;
    }

    @Override
    public Document validateAndToBson(JsonNode payload) {
        ensureObject(payload, supportedType().getWireValue());
        List<FieldErrorDetail> errors = new ArrayList<>();

        String productId = requireText(payload, "product_id", 128, errors);
        Integer quantity = requireIntMin(payload, "quantity", 1, errors);
        Decimal128 unitPrice = requireMoney(payload, "unit_price", "payload.", errors);
        String category = optionalText(payload, "category", 128, errors);
        String currency = optionalText(payload, "currency", 16, errors);

        throwIfErrors(supportedType().getWireValue(), errors);

        Document doc = new Document("product_id", productId)
                .append("quantity", quantity)
                .append("unit_price", unitPrice);
        putIfNotNull(doc, "category", category);
        putIfNotNull(doc, "currency", currency);
        return doc;
    }
}
