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
public class ProductViewPayloadValidator implements EventPayloadValidator {

    @Override
    public EventType supportedType() {
        return EventType.PRODUCT_VIEW;
    }

    @Override
    public Document validateAndToBson(JsonNode payload) {
        ensureObject(payload, supportedType().getWireValue());
        List<FieldErrorDetail> errors = new ArrayList<>();

        String productId = requireText(payload, "product_id", 128, errors);
        String category = requireText(payload, "category", 128, errors);
        Decimal128 price = requireMoney(payload, "price", "payload.", errors);
        String brand = optionalText(payload, "brand", 128, errors);
        String currency = optionalText(payload, "currency", 16, errors);
        String referrer = optionalText(payload, "referrer_product_id", 128, errors);

        throwIfErrors(supportedType().getWireValue(), errors);

        Document doc = new Document("product_id", productId)
                .append("category", category)
                .append("price", price);
        putIfNotNull(doc, "brand", brand);
        putIfNotNull(doc, "currency", currency);
        putIfNotNull(doc, "referrer_product_id", referrer);
        return doc;
    }
}
