package com.clickstream.api.validation;

import com.clickstream.api.dto.EventType;
import com.clickstream.api.dto.IngestionResponses.FieldErrorDetail;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.springframework.stereotype.Component;

import static com.clickstream.api.validation.PayloadValidationHelper.*;

@Component
public class FilterAppliedPayloadValidator implements EventPayloadValidator {

    private final ObjectMapper objectMapper;

    public FilterAppliedPayloadValidator(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Override
    public EventType supportedType() {
        return EventType.FILTER_APPLIED;
    }

    @Override
    public Document validateAndToBson(JsonNode payload) {
        ensureObject(payload, supportedType().getWireValue());
        List<FieldErrorDetail> errors = new ArrayList<>();

        JsonNode filtersNode = payload.get("filters");
        Map<String, Object> filtersMap = null;
        if (filtersNode == null || !filtersNode.isObject() || filtersNode.isEmpty()) {
            errors.add(new FieldErrorDetail("payload.filters", "must be a non-empty JSON object"));
        } else if (filtersNode.size() > 20) {
            errors.add(new FieldErrorDetail("payload.filters", "must contain at most 20 filter keys"));
        } else {
            filtersMap = objectMapper.convertValue(filtersNode, new TypeReference<>() {});
        }

        String category = optionalText(payload, "category", 128, errors);
        Integer resultCount = optionalIntMin(payload, "result_count", 0, errors);

        throwIfErrors(supportedType().getWireValue(), errors);

        Document doc = new Document("filters", new Document(filtersMap));
        putIfNotNull(doc, "category", category);
        putIfNotNull(doc, "result_count", resultCount);
        return doc;
    }
}
