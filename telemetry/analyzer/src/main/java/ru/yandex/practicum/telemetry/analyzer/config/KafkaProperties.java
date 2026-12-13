package ru.yandex.practicum.telemetry.analyzer.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

@Getter
@Setter
@ConfigurationProperties(prefix = "analyzer.kafka")
public class KafkaProperties {
    private String bootstrapServers = "localhost:9092";
    private Consumer hubs = new Consumer("telemetry.hubs.v1", "analyzer-hubs");
    private Consumer snapshots = new Consumer("telemetry.snapshots.v1", "analyzer-snapshots");

    @Getter
    @Setter
    public static class Consumer {
        private String topic;
        private String groupId;
        private String autoOffsetReset = "earliest";
        private int maxPollRecords = 50;
        private Duration pollTimeout = Duration.ofMillis(200);
        private Map<String, String> properties = new HashMap<>();

        public Consumer() {
        }

        public Consumer(String topic, String groupId) {
            this.topic = topic;
            this.groupId = groupId;
        }
    }
}
