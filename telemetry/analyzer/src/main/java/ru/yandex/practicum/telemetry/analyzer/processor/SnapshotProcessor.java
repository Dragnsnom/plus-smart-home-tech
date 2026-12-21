package ru.yandex.practicum.telemetry.analyzer.processor;

import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.telemetry.analyzer.config.AnalyzerKafkaConsumerFactory;
import ru.yandex.practicum.telemetry.analyzer.config.KafkaProperties;
import ru.yandex.practicum.telemetry.analyzer.service.SnapshotService;

import java.util.List;
import java.util.Map;

@Slf4j
@Component
@RequiredArgsConstructor
public class SnapshotProcessor {
    private final AnalyzerKafkaConsumerFactory consumerFactory;
    private final KafkaProperties properties;
    private final SnapshotService snapshotService;

    private volatile boolean running = true;
    private volatile KafkaConsumer<String, SensorsSnapshotAvro> consumer;

    public void start() {
        try (KafkaConsumer<String, SensorsSnapshotAvro> kafkaConsumer = consumerFactory.createSnapshotConsumer()) {
            consumer = kafkaConsumer;
            kafkaConsumer.subscribe(List.of(properties.getSnapshots().getTopic()));
            while (running) {
                ConsumerRecords<String, SensorsSnapshotAvro> records =
                        kafkaConsumer.poll(properties.getSnapshots().getPollTimeout());
                for (ConsumerRecord<String, SensorsSnapshotAvro> record : records) {
                    snapshotService.handle(record.value());
                    TopicPartition partition = new TopicPartition(record.topic(), record.partition());
                    kafkaConsumer.commitSync(Map.of(partition, new OffsetAndMetadata(record.offset() + 1)));
                }
            }
        } catch (WakeupException exception) {
            if (running) {
                throw exception;
            }
        } catch (Exception exception) {
            log.error("Snapshot processing stopped because of an error", exception);
        } finally {
            consumer = null;
            log.info("Snapshot processor stopped");
        }
    }

    @PreDestroy
    public void stop() {
        running = false;
        KafkaConsumer<String, SensorsSnapshotAvro> currentConsumer = consumer;
        if (currentConsumer != null) {
            currentConsumer.wakeup();
        }
    }
}
