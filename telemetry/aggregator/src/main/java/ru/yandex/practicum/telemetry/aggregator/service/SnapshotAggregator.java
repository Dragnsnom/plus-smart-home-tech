package ru.yandex.practicum.telemetry.aggregator.service;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Хранит снапшоты состояний по хабам и обновляет их событиями датчиков.
 * Используется только из потока цикла опроса, поэтому синхронизация не нужна.
 */
@Component
public class SnapshotAggregator {
    private final Map<String, SensorsSnapshotAvro> snapshots = new HashMap<>();

    /**
     * Применяет событие к снапшоту хаба.
     *
     * @return обновлённый снапшот или пустой Optional, если состояние не изменилось
     */
    public Optional<SensorsSnapshotAvro> updateState(SensorEventAvro event) {
        SensorsSnapshotAvro snapshot = snapshots.computeIfAbsent(event.getHubId(), this::newSnapshot);

        SensorStateAvro oldState = snapshot.getSensorsState().get(event.getId());
        if (oldState != null && !isNewer(event, oldState)) {
            return Optional.empty();
        }

        SensorStateAvro newState = SensorStateAvro.newBuilder()
                .setTimestamp(event.getTimestamp())
                .setData(event.getPayload())
                .build();
        snapshot.getSensorsState().put(event.getId(), newState);
        snapshot.setTimestamp(event.getTimestamp());
        return Optional.of(snapshot);
    }

    private boolean isNewer(SensorEventAvro event, SensorStateAvro oldState) {
        return !oldState.getTimestamp().isAfter(event.getTimestamp())
                && !oldState.getData().equals(event.getPayload());
    }

    private SensorsSnapshotAvro newSnapshot(String hubId) {
        return SensorsSnapshotAvro.newBuilder()
                .setHubId(hubId)
                .setTimestamp(Instant.EPOCH)
                .setSensorsState(new HashMap<>())
                .build();
    }
}
