package br.ufes.tastematch.kafka.streams;

import java.time.Instant;
import java.util.Map;

public record RetrainRequestedEvent(
        int schemaVersion,
        String eventId,
        String type,
        Instant requestedAt,
        String source,
        Map<String, Long> observedCounts,
        boolean force
) {
}
