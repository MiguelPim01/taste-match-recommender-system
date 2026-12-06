package br.ufes.tastematch.kafka.streams;

import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.Topology;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

public final class CepProcessorApplication {
    private static final Logger LOGGER = LoggerFactory.getLogger(CepProcessorApplication.class);

    private CepProcessorApplication() {
    }

    public static void main(String[] args) {
        CepSettings settings = CepSettings.fromEnvironment();
        Topology topology = CepTopology.build(settings);
        LOGGER.info("Topologia CEP:\n{}", topology.describe());

        KafkaStreams streams = new KafkaStreams(topology, settings.streamsProperties());
        Runtime.getRuntime().addShutdownHook(new Thread(
                () -> streams.close(Duration.ofSeconds(10)),
                "cep-processor-shutdown"
        ));
        streams.start();
        LOGGER.info("CEP processor iniciado com application.id={}", settings.applicationId());
    }
}
