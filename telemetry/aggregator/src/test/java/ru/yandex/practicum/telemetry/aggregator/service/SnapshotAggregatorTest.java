package ru.yandex.practicum.telemetry.aggregator.service;

import org.junit.jupiter.api.Test;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;

import java.time.Instant;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class SnapshotAggregatorTest {
    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

    private final SnapshotAggregator aggregator = new SnapshotAggregator();

    @Test
    void shouldCreateSnapshotOnFirstEvent() {
        Optional<SensorsSnapshotAvro> result = aggregator.updateState(event("hub-1", "light-1", T0, light(10)));

        assertThat(result).isPresent();
        SensorsSnapshotAvro snapshot = result.get();
        assertThat(snapshot.getHubId()).isEqualTo("hub-1");
        assertThat(snapshot.getTimestamp()).isEqualTo(T0);
        assertThat(snapshot.getSensorsState().get("light-1").getData()).isEqualTo(light(10));
        assertThat(snapshot.getSensorsState().get("light-1").getTimestamp()).isEqualTo(T0);
    }

    @Test
    void shouldIgnoreDuplicateAndOutdatedEvents() {
        aggregator.updateState(event("hub-1", "light-1", T0, light(10)));

        assertThat(aggregator.updateState(event("hub-1", "light-1", T0.plusSeconds(5), light(10)))).isEmpty();
        assertThat(aggregator.updateState(event("hub-1", "light-1", T0.minusSeconds(5), light(99)))).isEmpty();
    }

    @Test
    void shouldUpdateWhenNewerEventChangesData() {
        aggregator.updateState(event("hub-1", "light-1", T0, light(10)));

        Optional<SensorsSnapshotAvro> result =
                aggregator.updateState(event("hub-1", "light-1", T0.plusSeconds(1), light(20)));

        assertThat(result).isPresent();
        assertThat(result.get().getTimestamp()).isEqualTo(T0.plusSeconds(1));
        assertThat(result.get().getSensorsState().get("light-1").getData()).isEqualTo(light(20));
    }

    @Test
    void shouldKeepSnapshotsOfDifferentHubsSeparate() {
        aggregator.updateState(event("hub-1", "light-1", T0, light(10)));
        Optional<SensorsSnapshotAvro> second =
                aggregator.updateState(event("hub-2", "switch-1", T0, new SwitchSensorAvro(true)));

        assertThat(second).isPresent();
        assertThat(second.get().getHubId()).isEqualTo("hub-2");
        assertThat(second.get().getSensorsState()).containsOnlyKeys("switch-1");
    }

    private static LightSensorAvro light(int luminosity) {
        return new LightSensorAvro(80, luminosity);
    }

    private static SensorEventAvro event(String hubId, String sensorId, Instant timestamp, Object payload) {
        return SensorEventAvro.newBuilder()
                .setId(sensorId)
                .setHubId(hubId)
                .setTimestamp(timestamp)
                .setPayload(payload)
                .build();
    }
}
