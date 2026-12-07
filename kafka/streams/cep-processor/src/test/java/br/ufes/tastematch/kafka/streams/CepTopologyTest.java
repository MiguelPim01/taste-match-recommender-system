package br.ufes.tastematch.kafka.streams;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Cada situação de interesse é verificada com o TopologyTestDriver e timestamps controlados, sem broker.
 * Os limiares do teste são menores que os de produção: três eventos por lote e três visualizações na janela.
 */
class CepTopologyTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Instant BASE_TIME = Instant.parse("2026-12-05T20:00:00Z");
    private static final int BATCH_SIZE = 3;
    private static final int TRENDING_THRESHOLD = 3;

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
                BATCH_SIZE,
                2,
                4,
                TRENDING_THRESHOLD,
                60,
                10,
                10,
                "earliest"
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

    // ------------------------------------------------------------------ preparação e validação

    @Nested
    class Preparacao {
        @Test
        void keepsOnlyTheFieldsOfTheContractWhenTheJsonHasExtras() {
            String withExtras = """
                    {"schema_version":1,"event_id":"review-extra","type":"restaurant.rated",\
                    "user_id":"user-1","restaurant_id":"restaurant-1","occurred_at":"%s","stars":1,\
                    "fonte":"yelp","nota_interna":9}
                    """.formatted(BASE_TIME);

            reviews.pipeInput("user-1", withExtras, BASE_TIME);

            assertEquals("review-extra", readSituation().path("source_event_ids").get(0).asText());
        }

        @Test
        void discardsMalformedInputWithoutStoppingOtherBranches() {
            reviews.pipeInput("user-1", "{not-json", BASE_TIME);
            reviews.pipeInput("user-1", review("review-ok", "user-1", "restaurant-1", BASE_TIME, 1), BASE_TIME);

            assertEquals(List.of("review-ok"), sourceIdsOfEverySituation());
        }

        @ParameterizedTest(name = "contrato inválido: {0}")
        @ValueSource(strings = {
                """
                {"schema_version":2,"event_id":"v2","type":"restaurant.rated","user_id":"user-1",\
                "restaurant_id":"restaurant-1","occurred_at":"2026-12-05T20:00:00Z","stars":1}""",
                """
                {"schema_version":1,"event_id":"outro-tipo","type":"restaurant.viewed","user_id":"user-1",\
                "restaurant_id":"restaurant-1","occurred_at":"2026-12-05T20:00:00Z","stars":1}""",
                """
                {"schema_version":1,"event_id":" ","type":"restaurant.rated","user_id":"user-1",\
                "restaurant_id":"restaurant-1","occurred_at":"2026-12-05T20:00:00Z","stars":1}""",
                """
                {"schema_version":1,"event_id":"sem-usuario","type":"restaurant.rated","user_id":"",\
                "restaurant_id":"restaurant-1","occurred_at":"2026-12-05T20:00:00Z","stars":1}""",
                """
                {"schema_version":1,"event_id":"sem-restaurante","type":"restaurant.rated","user_id":"user-1",\
                "restaurant_id":"","occurred_at":"2026-12-05T20:00:00Z","stars":1}""",
                """
                {"schema_version":1,"event_id":"sem-horario","type":"restaurant.rated","user_id":"user-1",\
                "restaurant_id":"restaurant-1","stars":1}""",
                """
                {"schema_version":1,"event_id":"nota-invalida","type":"restaurant.rated","user_id":"user-1",\
                "restaurant_id":"restaurant-1","occurred_at":"2026-12-05T20:00:00Z","stars":9}""",
        })
        void discardsEventsThatDoNotSatisfyTheContract(String invalid) {
            reviews.pipeInput("user-1", invalid, BASE_TIME);

            assertTrue(situations.isEmpty());
            assertTrue(retraining.isEmpty(), "um evento inválido não pode entrar no lote de retreinamento");
        }

        @Test
        void publishesWithTheRestaurantKeyEvenWhenTheInputKeyIsTheUser() {
            reviews.pipeInput("user-1", review("review-key", "user-1", "restaurant-7", BASE_TIME, 1), BASE_TIME);

            assertEquals("restaurant-7", situations.readKeyValue().key);
        }
    }

    // ------------------------------------------------------------------ S1: avaliação crítica

    @Nested
    class AvaliacaoCritica {
        @ParameterizedTest(name = "nota {0} é crítica")
        @ValueSource(ints = {1, 2})
        void detectsReviewsAtOrBelowTheThreshold(int stars) {
            reviews.pipeInput(
                    "user-1",
                    review("review-" + stars, "user-1", "restaurant-1", BASE_TIME, stars),
                    BASE_TIME
            );

            JsonNode event = readSituation();
            assertEquals("critical-review", event.get("situation").asText());
            assertEquals("warning", event.get("severity").asText());
            assertEquals("restaurant-1", event.get("restaurant_id").asText());
            assertEquals("user-1", event.get("user_id").asText());
            assertEquals(stars, event.path("details").path("stars").asInt());
            assertEquals("situation:critical-review:review-" + stars, event.get("event_id").asText());
            assertEquals(List.of("review-" + stars), idList(event.path("source_event_ids")));
        }

        @ParameterizedTest(name = "nota {0} não é crítica")
        @ValueSource(ints = {3, 4, 5})
        void ignoresReviewsAboveTheThreshold(int stars) {
            reviews.pipeInput(
                    "user-1",
                    review("review-" + stars, "user-1", "restaurant-1", BASE_TIME, stars),
                    BASE_TIME
            );

            assertTrue(situations.isEmpty());
        }

        @Test
        void givesTheSameDerivedIdWhenTheReviewIsRedelivered() {
            String redelivered = review("review-repetida", "user-1", "restaurant-1", BASE_TIME, 1);

            reviews.pipeInput("user-1", redelivered, BASE_TIME);
            reviews.pipeInput("user-1", redelivered, BASE_TIME.plusSeconds(5));

            List<String> ids = everySituation().stream().map(event -> event.get("event_id").asText()).toList();
            assertEquals(
                    List.of("situation:critical-review:review-repetida", "situation:critical-review:review-repetida"),
                    ids
            );
        }
    }

    // ------------------------------------------------------------------ S2: restaurante em alta

    @Nested
    class RestauranteEmAlta {
        @Test
        void staysQuietBelowTheThresholdAndFiresOnceWhenItIsCrossed() {
            viewAt("restaurant-hot", 0);
            viewAt("restaurant-hot", 10);
            assertTrue(situations.isEmpty(), "duas visualizações não cruzam o limiar de três");

            viewAt("restaurant-hot", 20);

            JsonNode event = readSituation();
            assertEquals("trending-restaurant", event.get("situation").asText());
            assertEquals("info", event.get("severity").asText());
            assertEquals("restaurant-hot", event.get("restaurant_id").asText());
            assertTrue(event.get("user_id").isNull(), "a situação é do restaurante, não de um usuário");
            assertEquals(TRENDING_THRESHOLD, event.path("details").path("view_count").asInt());
            assertEquals(TRENDING_THRESHOLD, event.path("details").path("threshold").asInt());
            assertEquals(BASE_TIME.toString(), event.get("interval_start").asText());
            assertEquals(BASE_TIME.plusSeconds(60).toString(), event.get("interval_end").asText());
            assertEquals(
                    "situation:trending:restaurant-hot:" + BASE_TIME.toEpochMilli(),
                    event.get("event_id").asText()
            );

            viewAt("restaurant-hot", 30);
            assertTrue(situations.isEmpty(), "a quarta visualização não repete a situação da mesma janela");
        }

        @Test
        void countsEachRestaurantOnItsOwn() {
            viewAt("restaurant-a", 0);
            viewAt("restaurant-b", 1);
            viewAt("restaurant-a", 2);
            viewAt("restaurant-b", 3);
            assertTrue(situations.isEmpty());

            viewAt("restaurant-a", 4);

            JsonNode event = readSituation();
            assertEquals("restaurant-a", event.get("restaurant_id").asText());
            assertTrue(situations.isEmpty());
        }

        @Test
        void opensANewSituationForEachConsecutiveWindow() {
            viewAt("restaurant-hot", 0);
            viewAt("restaurant-hot", 10);
            viewAt("restaurant-hot", 20);
            JsonNode first = readSituation();

            viewAt("restaurant-hot", 60);
            viewAt("restaurant-hot", 70);
            viewAt("restaurant-hot", 80);
            JsonNode second = readSituation();

            assertNotEquals(first.get("event_id").asText(), second.get("event_id").asText());
            assertEquals(BASE_TIME.plusSeconds(60).toString(), second.get("interval_start").asText());
            assertEquals(BASE_TIME.plusSeconds(120).toString(), second.get("interval_end").asText());
        }

        @Test
        void acceptsALateViewInsideTheGracePeriod() {
            viewAt("restaurant-hot", 0);
            viewAt("restaurant-hot", 10);
            viewAt("restaurant-clock", 65);  // leva o tempo do fluxo para depois do fim da janela

            viewAt("restaurant-hot", 50);  // atrasada, mas ainda dentro dos 10 s de tolerância

            JsonNode event = readSituation();
            assertEquals("restaurant-hot", event.get("restaurant_id").asText());
            assertEquals(BASE_TIME.toString(), event.get("interval_start").asText());
        }

        @Test
        void dropsALateViewAfterTheGracePeriod() {
            viewAt("restaurant-hot", 0);
            viewAt("restaurant-hot", 10);
            viewAt("restaurant-clock", 95);  // passa do fim da janela mais a tolerância

            viewAt("restaurant-hot", 50);

            assertTrue(situations.isEmpty(), "a janela já fechou; a visualização atrasada não conta");
        }
    }

    // ------------------------------------------------------------------ S3: interesse convertido

    @Nested
    class InteresseConvertido {
        @ParameterizedTest(name = "visualização seguida de nota {0}")
        @ValueSource(ints = {4, 5})
        void detectsAViewFollowedByAPositiveReview(int stars) {
            views.pipeInput("user-1", view("view-1", "user-1", "restaurant-1", BASE_TIME), BASE_TIME);
            reviews.pipeInput(
                    "user-1",
                    review("review-1", "user-1", "restaurant-1", BASE_TIME.plusSeconds(120), stars),
                    BASE_TIME.plusSeconds(120)
            );

            JsonNode event = readSituation();
            assertEquals("interest-converted", event.get("situation").asText());
            assertEquals("info", event.get("severity").asText());
            assertEquals("before", event.get("allen_relation").asText());
            assertEquals("restaurant-1", event.get("restaurant_id").asText());
            assertEquals(stars, event.path("details").path("stars").asInt());
            assertEquals(List.of("view-1", "review-1"), idList(event.path("source_event_ids")));
            assertEquals("situation:converted:view-1:review-1", event.get("event_id").asText());
        }

        @Test
        void derivesTheIntervalFromTheViewToTheReview() {
            views.pipeInput("user-1", view("view-1", "user-1", "restaurant-1", BASE_TIME), BASE_TIME);
            reviews.pipeInput(
                    "user-1",
                    review("review-1", "user-1", "restaurant-1", BASE_TIME.plusSeconds(90), 5),
                    BASE_TIME.plusSeconds(90)
            );

            JsonNode event = readSituation();
            assertEquals(BASE_TIME.toString(), event.get("interval_start").asText());
            assertEquals(BASE_TIME.plusSeconds(90).toString(), event.get("interval_end").asText());
        }

        @Test
        void ignoresAReviewBelowThePositiveThreshold() {
            views.pipeInput("user-1", view("view-1", "user-1", "restaurant-1", BASE_TIME), BASE_TIME);
            reviews.pipeInput(
                    "user-1",
                    review("review-3", "user-1", "restaurant-1", BASE_TIME.plusSeconds(60), 3),
                    BASE_TIME.plusSeconds(60)
            );

            assertTrue(situations.isEmpty());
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

            assertTrue(situations.isEmpty(), "a avaliação é anterior: a relação Before é falsa");
        }

        @Test
        void rejectsConversionWhenBothInstantsAreEqual() {
            views.pipeInput("user-1", view("view-1", "user-1", "restaurant-1", BASE_TIME), BASE_TIME);
            reviews.pipeInput(
                    "user-1",
                    review("review-1", "user-1", "restaurant-1", BASE_TIME, 5),
                    BASE_TIME.plusSeconds(1)
            );

            assertTrue(situations.isEmpty(), "Before é estrito: instantes iguais não convertem");
        }

        @Test
        void doesNotPairDifferentUsers() {
            views.pipeInput("user-1", view("view-1", "user-1", "restaurant-1", BASE_TIME), BASE_TIME);
            reviews.pipeInput(
                    "user-2",
                    review("review-1", "user-2", "restaurant-1", BASE_TIME.plusSeconds(60), 5),
                    BASE_TIME.plusSeconds(60)
            );

            assertTrue(situations.isEmpty());
        }

        @Test
        void doesNotPairDifferentRestaurants() {
            views.pipeInput("user-1", view("view-1", "user-1", "restaurant-1", BASE_TIME), BASE_TIME);
            reviews.pipeInput(
                    "user-1",
                    review("review-1", "user-1", "restaurant-2", BASE_TIME.plusSeconds(60), 5),
                    BASE_TIME.plusSeconds(60)
            );

            assertTrue(situations.isEmpty());
        }

        @Test
        void doesNotPairEventsOutsideTheJoinWindow() {
            views.pipeInput("user-1", view("view-1", "user-1", "restaurant-1", BASE_TIME), BASE_TIME);
            Instant muchLater = BASE_TIME.plusSeconds(20 * 60);
            reviews.pipeInput("user-1", review("review-1", "user-1", "restaurant-1", muchLater, 5), muchLater);

            assertTrue(situations.isEmpty(), "vinte minutos excedem a janela de dez do join");
        }
    }

    // ------------------------------------------------------------------ S0: lote de retreinamento

    @Nested
    class LoteDeRetreinamento {
        @Test
        void staysQuietBelowTheBatchAndRequestsOnceAtTheLimit() {
            views.pipeInput("user-1", view("view-batch", "user-1", "restaurant-1", BASE_TIME), BASE_TIME);
            comments.pipeInput(
                    "user-1",
                    comment("comment-batch", "user-1", "restaurant-1", BASE_TIME.plusSeconds(1)),
                    BASE_TIME.plusSeconds(1)
            );
            assertTrue(retraining.isEmpty(), BATCH_SIZE - 1 + " eventos não fecham o lote");

            reviews.pipeInput(
                    "user-1",
                    review("review-batch", "user-1", "restaurant-1", BASE_TIME.plusSeconds(2), 3),
                    BASE_TIME.plusSeconds(2)
            );

            KeyValue<String, String> published = retraining.readKeyValue();
            assertEquals("ensemble", published.key);
            JsonNode event = parse(published.value);
            assertEquals("recommender.retrain.requested", event.get("type").asText());
            assertEquals("kafka-streams", event.get("source").asText());
            assertFalse(event.get("force").asBoolean());
            assertEquals(1, event.path("observed_counts").path("views").asInt());
            assertEquals(1, event.path("observed_counts").path("comments").asInt());
            assertEquals(1, event.path("observed_counts").path("reviews").asInt());
            assertEquals("retrain:streams:1-1-1", event.get("event_id").asText());
            assertTrue(retraining.isEmpty(), "um lote produz um único pedido");
        }

        @Test
        void opensANewBatchAfterEachRequest() {
            for (int index = 0; index < 2 * BATCH_SIZE; index++) {
                Instant timestamp = BASE_TIME.plusSeconds(index);
                views.pipeInput("user-1", view("view-" + index, "user-1", "restaurant-1", timestamp), timestamp);
            }

            List<String> ids = retraining.readValuesToList().stream()
                    .map(CepTopologyTest::parse)
                    .map(event -> event.get("event_id").asText())
                    .toList();

            assertEquals(List.of("retrain:streams:3-0-0", "retrain:streams:6-0-0"), ids);
        }

        @Test
        void derivesTheIdFromTheCumulativeCountsSoARedeliveryRepeatsIt() {
            for (int index = 0; index < BATCH_SIZE; index++) {
                Instant timestamp = BASE_TIME.plusSeconds(index);
                views.pipeInput("user-1", view("view-" + index, "user-1", "restaurant-1", timestamp), timestamp);
            }
            String firstId = parse(retraining.readValue()).get("event_id").asText();

            RetrainState replayed = RetrainState.empty()
                    .add("view", BATCH_SIZE)
                    .add("view", BATCH_SIZE)
                    .add("view", BATCH_SIZE);

            assertEquals("retrain:streams:3-0-0", firstId);
            assertEquals(3, replayed.views());
            assertTrue(replayed.due());
            assertEquals(0, replayed.eventsInBatch(), "o lote zera, as contagens acumuladas ficam");
        }

        @Test
        void countsEveryKindOfInteractionInTheSameBatch() {
            views.pipeInput("user-1", view("view-1", "user-1", "restaurant-1", BASE_TIME), BASE_TIME);
            views.pipeInput(
                    "user-2",
                    view("view-2", "user-2", "restaurant-2", BASE_TIME.plusSeconds(1)),
                    BASE_TIME.plusSeconds(1)
            );
            comments.pipeInput(
                    "user-3",
                    comment("comment-1", "user-3", "restaurant-1", BASE_TIME.plusSeconds(2)),
                    BASE_TIME.plusSeconds(2)
            );

            assertEquals("retrain:streams:2-1-0", parse(retraining.readValue()).get("event_id").asText());
        }
    }

    // ------------------------------------------------------------------ apoio

    private void viewAt(String restaurantId, long secondsFromBase) {
        Instant timestamp = BASE_TIME.plusSeconds(secondsFromBase);
        String userId = "user-" + restaurantId + "-" + secondsFromBase;
        views.pipeInput(userId, view("view-" + restaurantId + "-" + secondsFromBase, userId, restaurantId, timestamp),
                timestamp);
    }

    private JsonNode readSituation() {
        assertFalse(situations.isEmpty(), "nenhuma situação foi publicada");
        return parse(situations.readValue());
    }

    private List<JsonNode> everySituation() {
        return situations.readValuesToList().stream().map(CepTopologyTest::parse).toList();
    }

    private List<String> sourceIdsOfEverySituation() {
        return everySituation().stream().map(event -> event.path("source_event_ids").get(0).asText()).toList();
    }

    private static List<String> idList(JsonNode array) {
        return java.util.stream.StreamSupport.stream(array.spliterator(), false).map(JsonNode::asText).toList();
    }

    private static JsonNode parse(String json) {
        try {
            return JSON.readTree(json);
        } catch (IOException exception) {
            throw new UncheckedIOException(exception);
        }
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
