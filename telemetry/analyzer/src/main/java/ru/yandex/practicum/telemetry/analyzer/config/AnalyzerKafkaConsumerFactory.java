package ru.yandex.practicum.telemetry.analyzer.config;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.telemetry.analyzer.serialization.HubEventAvroDeserializer;
import ru.yandex.practicum.telemetry.analyzer.serialization.SensorsSnapshotAvroDeserializer;

import java.util.Properties;

@Component
@RequiredArgsConstructor
public class AnalyzerKafkaConsumerFactory {
    private final KafkaProperties properties;

    public KafkaConsumer<String, HubEventAvro> createHubEventConsumer() {
        return new KafkaConsumer<>(consumerProperties(
                properties.getHubs(), HubEventAvroDeserializer.class.getName()));
    }

    public KafkaConsumer<String, SensorsSnapshotAvro> createSnapshotConsumer() {
        return new KafkaConsumer<>(consumerProperties(
                properties.getSnapshots(), SensorsSnapshotAvroDeserializer.class.getName()));
    }

    private Properties consumerProperties(KafkaProperties.Consumer consumer, String valueDeserializer) {
        Properties result = new Properties();
        result.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, properties.getBootstrapServers());
        result.put(ConsumerConfig.GROUP_ID_CONFIG, consumer.getGroupId());
        result.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        result.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, valueDeserializer);
        result.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        result.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, consumer.getAutoOffsetReset());
        result.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, consumer.getMaxPollRecords());
        consumer.getProperties().forEach(result::put);
        return result;
    }
}
