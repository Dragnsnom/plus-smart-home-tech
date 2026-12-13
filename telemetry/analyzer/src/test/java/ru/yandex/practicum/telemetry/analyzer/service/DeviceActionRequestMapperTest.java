package ru.yandex.practicum.telemetry.analyzer.service;

import org.junit.jupiter.api.Test;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.telemetry.analyzer.entity.Action;
import ru.yandex.practicum.telemetry.analyzer.entity.ActionType;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class DeviceActionRequestMapperTest {
    private final DeviceActionRequestMapper mapper = new DeviceActionRequestMapper();

    @Test
    void shouldMapActionAndPreserveTimestamp() {
        Instant timestamp = Instant.parse("2026-12-13T15:00:00.123456789Z");

        DeviceActionRequest request = mapper.map("hub-1", "scenario-1", "sensor-1",
                new Action(ActionType.SET_VALUE, 22), timestamp);

        assertThat(request.getHubId()).isEqualTo("hub-1");
        assertThat(request.getScenarioName()).isEqualTo("scenario-1");
        assertThat(request.getAction().getSensorId()).isEqualTo("sensor-1");
        assertThat(request.getAction().getType()).isEqualTo(ActionTypeProto.SET_VALUE);
        assertThat(request.getAction().getValue()).isEqualTo(22);
        assertThat(request.getTimestamp().getSeconds()).isEqualTo(timestamp.getEpochSecond());
        assertThat(request.getTimestamp().getNanos()).isEqualTo(timestamp.getNano());
    }

    @Test
    void shouldLeaveOptionalValueEmpty() {
        DeviceActionRequest request = mapper.map("hub-1", "scenario-1", "sensor-1",
                new Action(ActionType.ACTIVATE, null), Instant.now());

        assertThat(request.getAction().hasValue()).isFalse();
    }
}
