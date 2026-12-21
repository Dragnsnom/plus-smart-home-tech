package ru.yandex.practicum.telemetry.aggregator.starter;

import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.telemetry.aggregator.config.KafkaClientFactory;
import ru.yandex.practicum.telemetry.aggregator.config.KafkaProperties;
import ru.yandex.practicum.telemetry.aggregator.service.SnapshotAggregator;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Класс AggregationStarter, ответственный за запуск агрегации данных.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class AggregationStarter {
    private static final Duration SHUTDOWN_TIMEOUT = Duration.ofSeconds(10);

    private final KafkaClientFactory clientFactory;
    private final KafkaProperties properties;
    private final SnapshotAggregator snapshotAggregator;

    private final Map<TopicPartition, OffsetAndMetadata> currentOffsets = new HashMap<>();
    private final CountDownLatch stopped = new CountDownLatch(1);

    private volatile boolean running = true;
    private volatile KafkaConsumer<String, SensorEventAvro> consumer;

    /**
     * Подписывается на топик событий датчиков, формирует снапшоты
     * и записывает изменившиеся снапшоты в Kafka.
     */
    public void start() {
        consumer = clientFactory.createConsumer();
        KafkaProducer<String, SpecificRecordBase> producer = clientFactory.createProducer();
        String snapshotsTopic = properties.getTopics().getSnapshots();

        try {
            consumer.subscribe(List.of(properties.getTopics().getSensors()));
            log.info("Агрегатор подписан на топик {}", properties.getTopics().getSensors());

            while (running) {
                ConsumerRecords<String, SensorEventAvro> records =
                        consumer.poll(properties.getConsumer().getPollTimeout());

                for (ConsumerRecord<String, SensorEventAvro> record : records) {
                    handleRecord(record, producer, snapshotsTopic);
                    currentOffsets.put(
                            new TopicPartition(record.topic(), record.partition()),
                            new OffsetAndMetadata(record.offset() + 1));
                }

                if (!records.isEmpty()) {
                    consumer.commitAsync(Map.copyOf(currentOffsets), (offsets, exception) -> {
                        if (exception != null) {
                            log.warn("Не удалось зафиксировать смещения {}", offsets, exception);
                        }
                    });
                }
            }
        } catch (WakeupException ignored) {
            // игнорируем - закрываем консьюмер и продюсер в блоке finally
        } catch (Exception e) {
            log.error("Ошибка во время обработки событий от датчиков", e);
        } finally {
            try {
                // сначала дописываем снапшоты из буфера продюсера, затем фиксируем смещения
                producer.flush();
                if (!currentOffsets.isEmpty()) {
                    consumer.commitSync(currentOffsets);
                }
            } catch (Exception e) {
                log.error("Ошибка при завершении работы агрегатора", e);
            } finally {
                log.info("Закрываем консьюмер");
                consumer.close();
                log.info("Закрываем продюсер");
                producer.close();
                consumer = null;
                stopped.countDown();
            }
        }
    }

    private void handleRecord(ConsumerRecord<String, SensorEventAvro> record,
                              KafkaProducer<String, SpecificRecordBase> producer,
                              String snapshotsTopic) {
        SensorEventAvro event = record.value();
        if (event == null) {
            return;
        }
        snapshotAggregator.updateState(event).ifPresent(snapshot -> send(producer, snapshotsTopic, snapshot));
    }

    private void send(KafkaProducer<String, SpecificRecordBase> producer, String topic, SensorsSnapshotAvro snapshot) {
        ProducerRecord<String, SpecificRecordBase> producerRecord = new ProducerRecord<>(
                topic, null, snapshot.getTimestamp().toEpochMilli(), snapshot.getHubId(), snapshot);
        producer.send(producerRecord, (metadata, exception) -> {
            if (exception != null) {
                log.error("Не удалось отправить снапшот хаба {}", snapshot.getHubId(), exception);
            }
        });
        log.debug("Снапшот хаба {} отправлен в {}", snapshot.getHubId(), topic);
    }

    /**
     * Прерывает цикл опроса при остановке приложения и ждёт,
     * пока буфер продюсера будет сброшен, а смещения зафиксированы.
     */
    @PreDestroy
    public void stop() {
        running = false;
        KafkaConsumer<String, SensorEventAvro> current = consumer;
        if (current == null) {
            return;
        }
        current.wakeup();
        try {
            if (!stopped.await(SHUTDOWN_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
                log.warn("Агрегатор не завершился за {}", SHUTDOWN_TIMEOUT);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
