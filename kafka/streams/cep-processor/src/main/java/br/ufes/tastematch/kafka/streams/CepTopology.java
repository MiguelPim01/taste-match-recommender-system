package br.ufes.tastematch.kafka.streams;

import br.ufes.tastematch.kafka.common.CommentEvent;
import br.ufes.tastematch.kafka.common.EventCodec;
import br.ufes.tastematch.kafka.common.EventKind;
import br.ufes.tastematch.kafka.common.InteractionEvent;
import br.ufes.tastematch.kafka.common.InvalidEventException;
import br.ufes.tastematch.kafka.common.ReviewEvent;
import br.ufes.tastematch.kafka.common.ViewEvent;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.JoinWindows;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.StreamJoined;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;

public final class CepTopology {
    private static final Logger LOGGER = LoggerFactory.getLogger(CepTopology.class);
    private static final Serde<String> STRING_SERDE = Serdes.String();

    private CepTopology() {
    }

    public static Topology build(CepSettings settings) {
        StreamsBuilder builder = new StreamsBuilder();
        EventCodec eventCodec = new EventCodec();

        KStream<String, ViewEvent> views = decode(
                builder.stream(CepSettings.VIEW_TOPIC, Consumed.with(STRING_SERDE, STRING_SERDE)),
                eventCodec,
                EventKind.VIEW,
                ViewEvent.class
        );
        KStream<String, CommentEvent> comments = decode(
                builder.stream(CepSettings.COMMENT_TOPIC, Consumed.with(STRING_SERDE, STRING_SERDE)),
                eventCodec,
                EventKind.COMMENT,
                CommentEvent.class
        );
        KStream<String, ReviewEvent> reviews = decode(
                builder.stream(CepSettings.REVIEW_TOPIC, Consumed.with(STRING_SERDE, STRING_SERDE)),
                eventCodec,
                EventKind.REVIEW,
                ReviewEvent.class
        );

        addCriticalReviewBranch(reviews, settings);
        addTrendingRestaurantBranch(views, settings);
        addInterestConvertedBranch(views, reviews, settings);
        addRetrainingBranch(views, comments, reviews, settings);

        return builder.build();
    }

    private static <T extends InteractionEvent> KStream<String, T> decode(
            KStream<String, String> source,
            EventCodec codec,
            EventKind kind,
            Class<T> type
    ) {
        return source
                .mapValues(raw -> decodeOrNull(codec, kind, type, raw))
                .filter((key, event) -> event != null);
    }

    private static <T extends InteractionEvent> T decodeOrNull(
            EventCodec codec,
            EventKind kind,
            Class<T> type,
            String raw
    ) {
        try {
            return type.cast(codec.decode(raw, kind));
        } catch (InvalidEventException | RuntimeException exception) {
            LOGGER.warn("Evento inválido descartado no tópico {}: {}", kind.topic(), exception.getMessage());
            return null;
        }
    }

    private static void addCriticalReviewBranch(KStream<String, ReviewEvent> reviews, CepSettings settings) {
        reviews
                .filter((key, review) -> review.stars() <= settings.criticalReviewMaxStars())
                .map((key, review) -> KeyValue.pair(
                        review.restaurantId(),
                        JsonSupport.encode(new SituationDetectedEvent(
                                1,
                                "situation:critical-review:" + review.eventId(),
                                SituationDetectedEvent.EVENT_TYPE,
                                "critical-review",
                                "warning",
                                now(),
                                review.userId(),
                                review.restaurantId(),
                                review.occurredAt(),
                                review.occurredAt(),
                                null,
                                List.of(review.eventId()),
                                Map.of("stars", review.stars())
                        ))
                ))
                .to(CepSettings.SITUATIONS_TOPIC, Produced.with(STRING_SERDE, STRING_SERDE));
    }

    private static void addTrendingRestaurantBranch(KStream<String, ViewEvent> views, CepSettings settings) {
        Duration windowSize = Duration.ofSeconds(settings.trendingWindowSeconds());
        views
                .selectKey((key, view) -> view.restaurantId())
                .groupByKey(Grouped.with(STRING_SERDE, JsonSupport.serde(ViewEvent.class)))
                .windowedBy(TimeWindows.ofSizeAndGrace(
                        windowSize,
                        Duration.ofSeconds(settings.windowGraceSeconds())
                ))
                .count(Materialized.as("trending-views-store"))
                .toStream()
                .filter((windowedRestaurant, count) -> count == settings.trendingViewThreshold())
                .map((windowedRestaurant, count) -> {
                    Instant start = Instant.ofEpochMilli(windowedRestaurant.window().start());
                    Instant end = Instant.ofEpochMilli(windowedRestaurant.window().end());
                    String restaurantId = windowedRestaurant.key();
                    SituationDetectedEvent event = new SituationDetectedEvent(
                            1,
                            "situation:trending:" + restaurantId + ":" + windowedRestaurant.window().start(),
                            SituationDetectedEvent.EVENT_TYPE,
                            "trending-restaurant",
                            "info",
                            now(),
                            null,
                            restaurantId,
                            start,
                            end,
                            null,
                            List.of(),
                            Map.of("view_count", count, "threshold", settings.trendingViewThreshold())
                    );
                    return KeyValue.pair(restaurantId, JsonSupport.encode(event));
                })
                .to(CepSettings.SITUATIONS_TOPIC, Produced.with(STRING_SERDE, STRING_SERDE));
    }

    private static void addInterestConvertedBranch(
            KStream<String, ViewEvent> views,
            KStream<String, ReviewEvent> reviews,
            CepSettings settings
    ) {
        KStream<String, ViewEvent> keyedViews = views.selectKey(
                (key, view) -> correlationKey(view.userId(), view.restaurantId())
        );
        KStream<String, ReviewEvent> positiveReviews = reviews
                .filter((key, review) -> review.stars() >= settings.positiveReviewMinStars())
                .selectKey((key, review) -> correlationKey(review.userId(), review.restaurantId()));

        keyedViews.join(
                        positiveReviews,
                        InterestPair::new,
                        JoinWindows.ofTimeDifferenceAndGrace(
                                Duration.ofMinutes(settings.conversionWindowMinutes()),
                                Duration.ofSeconds(settings.windowGraceSeconds())
                        ),
                        StreamJoined.with(
                                STRING_SERDE,
                                JsonSupport.serde(ViewEvent.class),
                                JsonSupport.serde(ReviewEvent.class)
                        )
                )
                .filter((key, pair) -> pair.view().occurredAt().isBefore(pair.review().occurredAt()))
                .map((key, pair) -> {
                    ViewEvent view = pair.view();
                    ReviewEvent review = pair.review();
                    SituationDetectedEvent event = new SituationDetectedEvent(
                            1,
                            "situation:converted:" + view.eventId() + ":" + review.eventId(),
                            SituationDetectedEvent.EVENT_TYPE,
                            "interest-converted",
                            "info",
                            now(),
                            view.userId(),
                            view.restaurantId(),
                            view.occurredAt(),
                            review.occurredAt(),
                            "before",
                            List.of(view.eventId(), review.eventId()),
                            Map.of("stars", review.stars())
                    );
                    return KeyValue.pair(view.restaurantId(), JsonSupport.encode(event));
                })
                .to(CepSettings.SITUATIONS_TOPIC, Produced.with(STRING_SERDE, STRING_SERDE));
    }

    private static void addRetrainingBranch(
            KStream<String, ViewEvent> views,
            KStream<String, CommentEvent> comments,
            KStream<String, ReviewEvent> reviews,
            CepSettings settings
    ) {
        KStream<String, String> interactionKinds = views.mapValues(view -> "view")
                .merge(comments.mapValues(comment -> "comment"))
                .merge(reviews.mapValues(review -> "review"));

        interactionKinds
                .selectKey((key, kind) -> "ensemble")
                .groupByKey(Grouped.with(STRING_SERDE, STRING_SERDE))
                .aggregate(
                        RetrainState::empty,
                        (key, kind, state) -> state.add(kind, settings.retrainMinEvents()),
                        Materialized.<String, RetrainState, KeyValueStore<Bytes, byte[]>>as("retrain-batch-store")
                                .withKeySerde(STRING_SERDE)
                                .withValueSerde(JsonSupport.serde(RetrainState.class))
                )
                .toStream()
                .filter((key, state) -> state.due())
                .mapValues(CepTopology::toRetrainEvent)
                .to(CepSettings.RETRAIN_TOPIC, Produced.with(STRING_SERDE, STRING_SERDE));
    }

    private static String toRetrainEvent(RetrainState state) {
        RetrainRequestedEvent event = new RetrainRequestedEvent(
                1,
                "retrain:streams:" + state.views() + "-" + state.comments() + "-" + state.reviews(),
                "recommender.retrain.requested",
                now(),
                "kafka-streams",
                Map.of(
                        "views", state.views(),
                        "comments", state.comments(),
                        "reviews", state.reviews()
                ),
                false
        );
        return JsonSupport.encode(event);
    }

    /** Milissegundos, como os produtores do backend: a precisão de nanossegundos só polui o painel. */
    private static Instant now() {
        return Instant.now().truncatedTo(ChronoUnit.MILLIS);
    }

    private static String correlationKey(String userId, String restaurantId) {
        return userId + "|" + restaurantId;
    }

    private record InterestPair(ViewEvent view, ReviewEvent review) {
    }
}
