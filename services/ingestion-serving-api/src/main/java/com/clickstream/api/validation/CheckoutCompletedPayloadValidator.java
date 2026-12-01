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
public class CheckoutCompletedPayloadValidator implements EventPayloadValidator {

    @Override
    public EventType supportedType() {
        return EventType.CHECKOUT_COMPLETED;
    }

    @Override
    public Document validateAndToBson(JsonNode payload) {
        ensureObject(payload, supportedType().getWireValue());
        List<FieldErrorDetail> errors = new ArrayList<>();

        String orderId = requireText(payload, "order_id", 128, errors);
        Decimal128 totalAmount = requireMoney(payload, "total_amount", "payload.", errors);
        Integer itemCount = requireIntMin(payload, "item_count", 1, errors);
        List<Document> items = requireCheckoutItems(payload, errors);
        String paymentMethod = optionalText(payload, "payment_method", 64, errors);
        String currency = optionalText(payload, "currency", 16, errors);

        throwIfErrors(supportedType().getWireValue(), errors);

        Document doc = new Document("order_id", orderId)
                .append("total_amount", totalAmount)
                .append("item_count", itemCount)
                .append("items", items);
        putIfNotNull(doc, "payment_method", paymentMethod);
        putIfNotNull(doc, "currency", currency);
        return doc;
    }
}
