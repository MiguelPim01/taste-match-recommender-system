package br.ufes.tastematch.kafka.streams;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CepTopologyTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Instant BASE_TIME = Instant.parse("2026-12-05T20:00:00Z");

    @TempDir
    Path stateDirectory;

    private TopologyTestDriver driver;
    private TestInputTopic<String, String> views;
    private TestInputTopic<String, String> comments;
    private TestInputTopic<String, String> reviews;
    private TestOutputTopic<String, String> situations;
    private TestOutputTopic<String, String> retraining;

    @BeforeEach
    void setUp() {
        CepSettings settings = new CepSettings(
                "dummy:9092",
                "cep-topology-test",
                3,
                2,
                4,
                3,
                60,
                10,
                10
        );
        Properties properties = settings.streamsProperties();
        properties.put(StreamsConfig.STATE_DIR_CONFIG, stateDirectory.toString());
        driver = new TopologyTestDriver(CepTopology.build(settings), properties);

        views = driver.createInputTopic(
                CepSettings.VIEW_TOPIC,
                Serdes.String().serializer(),
                Serdes.String().serializer()
        );
        comments = driver.createInputTopic(
                CepSettings.COMMENT_TOPIC,
                Serdes.String().serializer(),
                Serdes.String().serializer()
        );
        reviews = driver.createInputTopic(
                CepSettings.REVIEW_TOPIC,
                Serdes.String().serializer(),
                Serdes.String().serializer()
        );
        situations = driver.createOutputTopic(
                CepSettings.SITUATIONS_TOPIC,
                Serdes.String().deserializer(),
                Serdes.String().deserializer()
        );
        retraining = driver.createOutputTopic(
                CepSettings.RETRAIN_TOPIC,
                Serdes.String().deserializer(),
                Serdes.String().deserializer()
        );
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    @Test
    void detectsOnlyCriticalReviews() throws IOException {
        reviews.pipeInput("user-1", review("review-critical", "user-1", "restaurant-1", BASE_TIME, 2), BASE_TIME);

        assertFalse(situations.isEmpty());
        JsonNode event = JSON.readTree(situations.readValue());
        assertEquals("critical-review", event.get("situation").asText());
        assertEquals("warning", event.get("severity").asText());
        assertEquals("restaurant-1", event.get("restaurant_id").asText());
        assertEquals(2, event.path("details").path("stars").asInt());

        reviews.pipeInput(
                "user-2",
                review("review-regular", "user-2", "restaurant-1", BASE_TIME.plusSeconds(1), 3),
                BASE_TIME.plusSeconds(1)
        );
        assertTrue(situations.isEmpty());
    }

    @Test
    void detectsTrendingRestaurantOnceWhenThresholdIsCrossed() throws IOException {
        for (int index = 0; index < 3; index++) {
            Instant timestamp = BASE_TIME.plusSeconds(index * 10L);
            views.pipeInput(
                    "user-" + index,
                    view("view-" + index, "user-" + index, "restaurant-hot", timestamp),
                    timestamp
            );
        }

        assertFalse(situations.isEmpty());
        JsonNode event = JSON.readTree(situations.readValue());
        assertEquals("trending-restaurant", event.get("situation").asText());
        assertEquals(3, event.path("details").path("view_count").asInt());
        assertEquals(BASE_TIME.toString(), event.get("interval_start").asText());
        assertEquals(BASE_TIME.plusSeconds(60).toString(), event.get("interval_end").asText());

        views.pipeInput(
                "user-4",
                view("view-4", "user-4", "restaurant-hot", BASE_TIME.plusSeconds(30)),
                BASE_TIME.plusSeconds(30)
        );
        assertTrue(situations.isEmpty());
    }

    @Test
    void joinsViewAndPositiveReviewUsingAllenBeforeRelation() throws IOException {
        views.pipeInput(
                "user-1",
                view("view-converted", "user-1", "restaurant-1", BASE_TIME),
                BASE_TIME
        );
        reviews.pipeInput(
                "user-1",
                review("review-converted", "user-1", "restaurant-1", BASE_TIME.plusSeconds(120), 5),
                BASE_TIME.plusSeconds(120)
        );

        assertFalse(situations.isEmpty());
        JsonNode event = JSON.readTree(situations.readValue());
        assertEquals("interest-converted", event.get("situation").asText());
        assertEquals("before", event.get("allen_relation").asText());
        assertEquals("view-converted", event.path("source_event_ids").get(0).asText());
        assertEquals("review-converted", event.path("source_event_ids").get(1).asText());
    }

    @Test
    void rejectsConversionWhenBusinessTimeDoesNotSatisfyBefore() {
        views.pipeInput(
                "user-1",
                view("view-late", "user-1", "restaurant-1", BASE_TIME.plusSeconds(60)),
                BASE_TIME
        );
        reviews.pipeInput(
                "user-1",
                review("review-early", "user-1", "restaurant-1", BASE_TIME, 5),
                BASE_TIME.plusSeconds(30)
        );

        assertTrue(situations.isEmpty());
    }

    @Test
    void requestsRetrainingAtExactBatchSizeWithCumulativeCounts() throws IOException {
        views.pipeInput("user-1", view("view-batch", "user-1", "restaurant-1", BASE_TIME), BASE_TIME);
        comments.pipeInput(
                "user-1",
                comment("comment-batch", "user-1", "restaurant-1", BASE_TIME.plusSeconds(1)),
                BASE_TIME.plusSeconds(1)
        );
        assertTrue(retraining.isEmpty());

        reviews.pipeInput(
                "user-1",
                review("review-batch", "user-1", "restaurant-1", BASE_TIME.plusSeconds(2), 3),
                BASE_TIME.plusSeconds(2)
        );

        assertFalse(retraining.isEmpty());
        JsonNode event = JSON.readTree(retraining.readValue());
        assertEquals("recommender.retrain.requested", event.get("type").asText());
        assertEquals("kafka-streams", event.get("source").asText());
        assertEquals(1, event.path("observed_counts").path("views").asInt());
        assertEquals(1, event.path("observed_counts").path("comments").asInt());
        assertEquals(1, event.path("observed_counts").path("reviews").asInt());
    }

    @Test
    void discardsMalformedInputWithoutStoppingOtherBranches() {
        reviews.pipeInput("user-1", "{not-json", BASE_TIME);

        assertTrue(situations.isEmpty());
        assertTrue(retraining.isEmpty());
    }

    private static String view(String eventId, String userId, String restaurantId, Instant occurredAt) {
        return """
                {"schema_version":1,"event_id":"%s","type":"restaurant.viewed",\
                "user_id":"%s","restaurant_id":"%s","occurred_at":"%s"}
                """.formatted(eventId, userId, restaurantId, occurredAt);
    }

    private static String comment(String eventId, String userId, String restaurantId, Instant occurredAt) {
        return """
                {"schema_version":1,"event_id":"%s","type":"restaurant.commented",\
                "user_id":"%s","restaurant_id":"%s","occurred_at":"%s","text":"ótimo"}
                """.formatted(eventId, userId, restaurantId, occurredAt);
    }

    private static String review(
            String eventId,
            String userId,
            String restaurantId,
            Instant occurredAt,
            int stars
    ) {
        return """
                {"schema_version":1,"event_id":"%s","type":"restaurant.rated",\
                "user_id":"%s","restaurant_id":"%s","occurred_at":"%s","stars":%d}
                """.formatted(eventId, userId, restaurantId, occurredAt, stars);
    }
}
