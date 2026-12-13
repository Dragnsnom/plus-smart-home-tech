package ru.yandex.practicum.telemetry.analyzer.processor;

import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.telemetry.analyzer.config.AnalyzerKafkaConsumerFactory;
import ru.yandex.practicum.telemetry.analyzer.config.KafkaProperties;
import ru.yandex.practicum.telemetry.analyzer.service.HubEventService;

import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class HubEventProcessor implements Runnable {
    private final AnalyzerKafkaConsumerFactory consumerFactory;
    private final KafkaProperties properties;
    private final HubEventService hubEventService;

    private volatile boolean running = true;
    private volatile KafkaConsumer<String, HubEventAvro> consumer;

    @Override
    public void run() {
        try (KafkaConsumer<String, HubEventAvro> kafkaConsumer = consumerFactory.createHubEventConsumer()) {
            consumer = kafkaConsumer;
            kafkaConsumer.subscribe(List.of(properties.getHubs().getTopic()));
            while (running) {
                ConsumerRecords<String, HubEventAvro> records =
                        kafkaConsumer.poll(properties.getHubs().getPollTimeout());
                for (ConsumerRecord<String, HubEventAvro> record : records) {
                    hubEventService.handle(record.value());
                }
                if (!records.isEmpty()) {
                    kafkaConsumer.commitSync();
                }
            }
        } catch (WakeupException exception) {
            if (running) {
                throw exception;
            }
        } catch (Exception exception) {
            log.error("Hub event processing stopped because of an error", exception);
        } finally {
            consumer = null;
            log.info("Hub event processor stopped");
        }
    }

    @PreDestroy
    public void stop() {
        running = false;
        KafkaConsumer<String, HubEventAvro> currentConsumer = consumer;
        if (currentConsumer != null) {
            currentConsumer.wakeup();
        }
    }
}
