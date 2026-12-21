package ru.yandex.practicum.telemetry.aggregator.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

/**
 * Внешняя конфигурация Kafka для сервиса Aggregator.
 * Любые настройки консьюмера и продюсера задаются в секции {@code properties}
 * и передаются клиентам Kafka как есть.
 */
@Getter
@Setter
@ConfigurationProperties(prefix = "aggregator.kafka")
public class KafkaProperties {
    private Topics topics = new Topics();
    private Consumer consumer = new Consumer();
    private Producer producer = new Producer();

    @Getter
    @Setter
    public static class Topics {
        private String sensors = "telemetry.sensors.v1";
        private String snapshots = "telemetry.snapshots.v1";
    }

    @Getter
    @Setter
    public static class Consumer {
        private Duration pollTimeout = Duration.ofMillis(100);
        private Map<String, String> properties = new HashMap<>();

        public Properties asProperties() {
            return toProperties(properties);
        }
    }

    @Getter
    @Setter
    public static class Producer {
        private Map<String, String> properties = new HashMap<>();

        public Properties asProperties() {
            return toProperties(properties);
        }
    }

    private static Properties toProperties(Map<String, String> source) {
        Properties result = new Properties();
        result.putAll(source);
        return result;
    }
}
