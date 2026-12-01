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
public class CheckoutStartedPayloadValidator implements EventPayloadValidator {

    @Override
    public EventType supportedType() {
        return EventType.CHECKOUT_STARTED;
    }

    @Override
    public Document validateAndToBson(JsonNode payload) {
        ensureObject(payload, supportedType().getWireValue());
        List<FieldErrorDetail> errors = new ArrayList<>();

        Decimal128 cartValue = requireMoney(payload, "cart_value", "payload.", errors);
        Integer itemCount = requireIntMin(payload, "item_count", 1, errors);
        List<Document> items = requireCheckoutItems(payload, errors);
        String couponCode = optionalText(payload, "coupon_code", 64, errors);
        String currency = optionalText(payload, "currency", 16, errors);

        throwIfErrors(supportedType().getWireValue(), errors);

        Document doc = new Document("cart_value", cartValue)
                .append("item_count", itemCount)
                .append("items", items);
        putIfNotNull(doc, "coupon_code", couponCode);
        putIfNotNull(doc, "currency", currency);
        return doc;
    }
}
