package ru.yandex.practicum.telemetry.aggregator.config;

import lombok.RequiredArgsConstructor;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

/**
 * Создаёт клиентов Kafka по внешней конфигурации.
 * Жизненным циклом клиентов управляет {@code AggregationStarter}.
 */
@Component
@RequiredArgsConstructor
public class KafkaClientFactory {
    private final KafkaProperties properties;

    public KafkaConsumer<String, SensorEventAvro> createConsumer() {
        return new KafkaConsumer<>(properties.getConsumer().asProperties());
    }

    public KafkaProducer<String, SpecificRecordBase> createProducer() {
        return new KafkaProducer<>(properties.getProducer().asProperties());
    }
}
