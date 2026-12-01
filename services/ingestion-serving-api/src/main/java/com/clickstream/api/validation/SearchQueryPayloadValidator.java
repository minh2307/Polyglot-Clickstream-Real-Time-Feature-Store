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
public class SearchQueryPayloadValidator implements EventPayloadValidator {

    @Override
    public EventType supportedType() {
        return EventType.SEARCH_QUERY;
    }

    @Override
    public Document validateAndToBson(JsonNode payload) {
        ensureObject(payload, supportedType().getWireValue());
        List<FieldErrorDetail> errors = new ArrayList<>();

        String keyword = requireText(payload, "keyword", 200, errors);
        Integer resultCount = requireIntMin(payload, "result_count", 0, errors);
        String category = optionalText(payload, "category", 128, errors);
        String sortBy = optionalText(payload, "sort_by", 64, errors);

        throwIfErrors(supportedType().getWireValue(), errors);

        Document doc = new Document("keyword", keyword)
                .append("result_count", resultCount);
        putIfNotNull(doc, "category", category);
        putIfNotNull(doc, "sort_by", sortBy);
        return doc;
    }
}
