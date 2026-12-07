package com.clickstream.api.validation;

import com.clickstream.api.config.AppProperties;
import com.clickstream.api.dto.EventContextDto;
import com.clickstream.api.dto.EventEnvelopeRequest;
import com.clickstream.api.dto.EventType;
import com.clickstream.api.dto.IngestionResponses.FieldErrorDetail;
import com.clickstream.api.exception.EventValidationException;
import com.clickstream.api.model.EventDocument;
import com.clickstream.api.filter.TraceFilter;
import org.slf4j.MDC;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.bson.Document;
import org.springframework.stereotype.Component;

/**
 * Validates canonical event envelopes, enforces source/time guards, and builds EventDocument.
 */
@Component
public class EventEnvelopeValidator {

    private final Validator beanValidator;
    private final Map<EventType, EventPayloadValidator> payloadValidators;
    private final AppProperties properties;
    private final Clock clock;

    public EventEnvelopeValidator(
            Validator beanValidator,
            List<EventPayloadValidator> validators,
            AppProperties properties,
            Clock clock) {
        this.beanValidator = beanValidator;
        this.payloadValidators = validators.stream()
                .collect(Collectors.toUnmodifiableMap(EventPayloadValidator::supportedType, Function.identity()));
        this.properties = properties;
        this.clock = clock;
    }

    public EventDocument validateAndBuildDocument(EventEnvelopeRequest request) {
        Set<ConstraintViolation<EventEnvelopeRequest>> violations = beanValidator.validate(request);
        if (!violations.isEmpty()) {
            List<FieldErrorDetail> details = violations.stream()
                    .map(v -> new FieldErrorDetail(v.getPropertyPath().toString(), v.getMessage()))
                    .toList();
            throw new EventValidationException("VALIDATION_ERROR", "Invalid event envelope", details);
        }

        if (!request.eventType().isClientAllowed() || !request.source().isPublicApiAllowed()) {
            throw new EventValidationException(
                    "INVALID_EVENT_SOURCE",
                    "Event type '" + request.eventType().getWireValue()
                            + "' or source '" + request.source().getWireValue()
                            + "' is not allowed on public ingestion API",
                    List.of(new FieldErrorDetail("event_type", "not permitted from public client"))
            );
        }

        String schemaVersion = request.schemaVersion();
        if (!"1".equals(schemaVersion) && !schemaVersion.startsWith("1.")) {
            throw new EventValidationException(
                    "UNSUPPORTED_SCHEMA_VERSION",
                    "Unsupported schema_version: " + schemaVersion,
                    List.of(new FieldErrorDetail("schema_version", "only major version 1.x is supported"))
            );
        }

        Instant now = Instant.now(clock);
        Instant maxAllowed = now.plusSeconds(properties.getIngestion().getMaxFutureSkewSeconds());
        if (request.eventTimestamp().isAfter(maxAllowed)) {
            throw new EventValidationException(
                    "INVALID_TIMESTAMP_FUTURE",
                    "event_timestamp exceeds allowed future clock skew",
                    List.of(new FieldErrorDetail("event_timestamp", "cannot be more than "
                            + properties.getIngestion().getMaxFutureSkewSeconds() + "s in the future"))
            );
        }

        EventPayloadValidator payloadValidator = payloadValidators.get(request.eventType());
        if (payloadValidator == null) {
            throw new EventValidationException(
                    "VALIDATION_ERROR",
                    "No validator registered for event_type: " + request.eventType().getWireValue()
            );
        }

        Document payloadDoc = payloadValidator.validateAndToBson(request.payload());
        Document contextDoc = sanitizeContext(request.context());

        EventDocument doc = new EventDocument();
        doc.setEventId(request.eventId());
        doc.setSchemaVersion(request.schemaVersion());
        doc.setEventType(request.eventType().getWireValue());
        doc.setSource(request.source().getWireValue());
        doc.setUserId(request.userId().trim());
        doc.setSessionId(request.sessionId().trim());
        doc.setEventTimestamp(request.eventTimestamp());
        doc.setIngestedAt(now);
        doc.setTraceId(MDC.get(TraceFilter.TRACE_KEY));
        doc.setPayload(payloadDoc);
        doc.setContext(contextDoc);
        // expires_at intentionally NOT populated at ingestion (Bronze-First Retention Gate)
        return doc;
    }

    private Document sanitizeContext(EventContextDto context) {
        if (context == null) {
            return null;
        }
        Document doc = new Document();
        if (context.device() != null) {
            Document deviceDoc = new Document();
            if (context.device().type() != null && !context.device().type().isBlank()) {
                deviceDoc.append("type", context.device().type().trim());
            }
            if (context.device().os() != null && !context.device().os().isBlank()) {
                deviceDoc.append("os", context.device().os().trim());
            }
            if (!deviceDoc.isEmpty()) {
                doc.append("device", deviceDoc);
            }
        }
        if (context.utm() != null) {
            Document utmDoc = new Document();
            if (context.utm().source() != null && !context.utm().source().isBlank()) {
                utmDoc.append("source", context.utm().source().trim());
            }
            if (context.utm().campaign() != null && !context.utm().campaign().isBlank()) {
                utmDoc.append("campaign", context.utm().campaign().trim());
            }
            if (!utmDoc.isEmpty()) {
                doc.append("utm", utmDoc);
            }
        }
        if (context.pagePath() != null && !context.pagePath().isBlank()) {
            String sanitizedPath = stripQueryAndFragment(context.pagePath().trim());
            if (!sanitizedPath.isBlank()) {
                doc.append("page_path", sanitizedPath);
            }
        }
        if (context.ipHash() != null && !context.ipHash().isBlank()) {
            doc.append("ip_hash", context.ipHash().trim());
        }
        return doc.isEmpty() ? null : doc;
    }

    private static String stripQueryAndFragment(String rawPath) {
        int queryIdx = rawPath.indexOf('?');
        int fragIdx = rawPath.indexOf('#');
        int cut = rawPath.length();
        if (queryIdx >= 0) {
            cut = Math.min(cut, queryIdx);
        }
        if (fragIdx >= 0) {
            cut = Math.min(cut, fragIdx);
        }
        return rawPath.substring(0, cut);
    }
}
