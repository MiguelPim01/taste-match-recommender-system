package br.ufes.tastematch.kafka.streams;

import java.time.Instant;
import java.util.List;
import java.util.Map;

public record SituationDetectedEvent(
        int schemaVersion,
        String eventId,
        String type,
        String situation,
        String severity,
        Instant detectedAt,
        String userId,
        String restaurantId,
        Instant intervalStart,
        Instant intervalEnd,
        String allenRelation,
        List<String> sourceEventIds,
        Map<String, Object> details
) {
    public static final String EVENT_TYPE = "situation.detected";
}
