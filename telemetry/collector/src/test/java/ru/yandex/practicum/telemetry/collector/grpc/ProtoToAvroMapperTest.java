package ru.yandex.practicum.telemetry.collector.grpc;

import com.google.protobuf.Timestamp;
import org.junit.jupiter.api.Test;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.ConditionOperationProto;
import ru.yandex.practicum.grpc.telemetry.event.ConditionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioAddedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioConditionProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.grpc.telemetry.event.TemperatureSensorProto;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class ProtoToAvroMapperTest {
    private final ProtoToAvroMapper mapper = new ProtoToAvroMapper();

    @Test
    void shouldMapSensorEvent() {
        SensorEventProto proto = SensorEventProto.newBuilder()
                .setId("t-1")
                .setHubId("hub-1")
                .setTimestamp(Timestamp.newBuilder().setSeconds(1_700_000_000L).setNanos(123_000_000))
                .setTemperatureSensor(TemperatureSensorProto.newBuilder().setTemperatureC(21).setTemperatureF(70))
                .build();

        SensorEventAvro avro = mapper.toAvro(proto);

        assertThat(avro.getId()).isEqualTo("t-1");
        assertThat(avro.getHubId()).isEqualTo("hub-1");
        assertThat(avro.getTimestamp()).isEqualTo(Instant.ofEpochSecond(1_700_000_000L, 123_000_000));
        assertThat(avro.getPayload()).isEqualTo(new TemperatureSensorAvro(21, 70));
    }

    @Test
    void shouldMapScenarioWithOptionalValues() {
        HubEventProto proto = HubEventProto.newBuilder()
                .setHubId("hub-1")
                .setScenarioAdded(ScenarioAddedEventProto.newBuilder()
                        .setName("light")
                        .addCondition(ScenarioConditionProto.newBuilder()
                                .setSensorId("m-1")
                                .setType(ConditionTypeProto.MOTION)
                                .setOperation(ConditionOperationProto.EQUALS)
                                .setBoolValue(true))
                        .addAction(DeviceActionProto.newBuilder()
                                .setSensorId("s-1")
                                .setType(ActionTypeProto.ACTIVATE)))
                .build();

        HubEventAvro avro = mapper.toAvro(proto);

        ScenarioAddedEventAvro scenario = (ScenarioAddedEventAvro) avro.getPayload();
        assertThat(scenario.getConditions().get(0).getValue()).isEqualTo(true);
        assertThat(scenario.getActions().get(0).getValue()).isNull();
    }
}
