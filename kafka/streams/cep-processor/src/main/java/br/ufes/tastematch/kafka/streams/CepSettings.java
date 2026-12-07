package br.ufes.tastematch.kafka.streams;

import br.ufes.tastematch.kafka.common.AppEnvironment;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;

import java.util.Properties;

public record CepSettings(
        String bootstrapServers,
        String applicationId,
        int retrainMinEvents,
        int criticalReviewMaxStars,
        int positiveReviewMinStars,
        int trendingViewThreshold,
        int trendingWindowSeconds,
        int windowGraceSeconds,
        int conversionWindowMinutes,
        String autoOffsetReset
) {
    public static final String VIEW_TOPIC = "view-restaurant";
    public static final String COMMENT_TOPIC = "comment-restaurant";
    public static final String REVIEW_TOPIC = "review-restaurant";
    public static final String RETRAIN_TOPIC = "recommender-retrain";
    public static final String SITUATIONS_TOPIC = "detected-situations";

    public CepSettings {
        requireNotBlank(bootstrapServers, "bootstrapServers");
        requireNotBlank(applicationId, "applicationId");
        requirePositive(retrainMinEvents, "retrainMinEvents");
        requireStar(criticalReviewMaxStars, "criticalReviewMaxStars");
        requireStar(positiveReviewMinStars, "positiveReviewMinStars");
        requirePositive(trendingViewThreshold, "trendingViewThreshold");
        requirePositive(trendingWindowSeconds, "trendingWindowSeconds");
        requirePositive(windowGraceSeconds, "windowGraceSeconds");
        requirePositive(conversionWindowMinutes, "conversionWindowMinutes");
        requireOffsetReset(autoOffsetReset);
    }

    public static CepSettings fromEnvironment() {
        return new CepSettings(
                AppEnvironment.value("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
                AppEnvironment.value("STREAMS_APPLICATION_ID", "taste-match-cep-v1"),
                AppEnvironment.positiveInt("RETRAIN_MIN_EVENTS", 300),
                AppEnvironment.positiveInt("CRITICAL_REVIEW_MAX_STARS", 2),
                AppEnvironment.positiveInt("POSITIVE_REVIEW_MIN_STARS", 4),
                AppEnvironment.positiveInt("TRENDING_VIEW_THRESHOLD", 3),
                AppEnvironment.positiveInt("TRENDING_WINDOW_SECONDS", 60),
                AppEnvironment.positiveInt("WINDOW_GRACE_SECONDS", 10),
                AppEnvironment.positiveInt("CONVERSION_WINDOW_MINUTES", 10),
                AppEnvironment.value("STREAMS_AUTO_OFFSET_RESET", "latest")
        );
    }

    public Properties streamsProperties() {
        Properties properties = new Properties();
        properties.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId);
        properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        properties.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        // Só vale na primeira subida: depois disso a aplicação retoma os offsets confirmados e restaura o estado.
        // "latest" mantém a carga histórica do Yelp fora das detecções; "earliest" reprocessa tudo desde o início.
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, autoOffsetReset);
        properties.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        properties.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1_000);
        return properties;
    }

    private static void requireNotBlank(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " não pode ser vazio");
        }
    }

    private static void requirePositive(int value, String field) {
        if (value <= 0) {
            throw new IllegalArgumentException(field + " deve ser maior que zero");
        }
    }

    private static void requireOffsetReset(String value) {
        if (!"latest".equals(value) && !"earliest".equals(value) && !"none".equals(value)) {
            throw new IllegalArgumentException("autoOffsetReset deve ser latest, earliest ou none");
        }
    }

    private static void requireStar(int value, String field) {
        if (value < 1 || value > 5) {
            throw new IllegalArgumentException(field + " deve estar entre 1 e 5");
        }
    }
}
