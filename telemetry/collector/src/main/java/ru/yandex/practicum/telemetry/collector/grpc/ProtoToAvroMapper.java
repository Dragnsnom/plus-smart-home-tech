package ru.yandex.practicum.telemetry.collector.grpc;

import com.google.protobuf.Timestamp;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.grpc.telemetry.event.ClimateSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.LightSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.MotionSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioAddedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioConditionProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SwitchSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.TemperatureSensorProto;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.time.Instant;

/**
 * Преобразует события, полученные по gRPC (Protobuf), в Avro-записи для Kafka.
 */
@Component
public class ProtoToAvroMapper {

    public SensorEventAvro toAvro(SensorEventProto event) {
        return SensorEventAvro.newBuilder()
                .setId(event.getId())
                .setHubId(event.getHubId())
                .setTimestamp(toInstant(event.hasTimestamp() ? event.getTimestamp() : null))
                .setPayload(sensorPayload(event))
                .build();
    }

    public HubEventAvro toAvro(HubEventProto event) {
        return HubEventAvro.newBuilder()
                .setHubId(event.getHubId())
                .setTimestamp(toInstant(event.hasTimestamp() ? event.getTimestamp() : null))
                .setPayload(hubPayload(event))
                .build();
    }

    private Object sensorPayload(SensorEventProto event) {
        return switch (event.getPayloadCase()) {
            case MOTION_SENSOR -> {
                MotionSensorProto p = event.getMotionSensor();
                yield new MotionSensorAvro(p.getLinkQuality(), p.getMotion(), p.getVoltage());
            }
            case TEMPERATURE_SENSOR -> {
                TemperatureSensorProto p = event.getTemperatureSensor();
                yield new TemperatureSensorAvro(p.getTemperatureC(), p.getTemperatureF());
            }
            case LIGHT_SENSOR -> {
                LightSensorProto p = event.getLightSensor();
                yield new LightSensorAvro(p.getLinkQuality(), p.getLuminosity());
            }
            case CLIMATE_SENSOR -> {
                ClimateSensorProto p = event.getClimateSensor();
                yield new ClimateSensorAvro(p.getTemperatureC(), p.getHumidity(), p.getCo2Level());
            }
            case SWITCH_SENSOR -> {
                SwitchSensorProto p = event.getSwitchSensor();
                yield new SwitchSensorAvro(p.getState());
            }
            case PAYLOAD_NOT_SET -> throw new IllegalArgumentException(
                    "Не задан тип события датчика " + event.getId());
        };
    }

    private Object hubPayload(HubEventProto event) {
        return switch (event.getPayloadCase()) {
            case DEVICE_ADDED -> new DeviceAddedEventAvro(
                    event.getDeviceAdded().getId(),
                    DeviceTypeAvro.valueOf(event.getDeviceAdded().getType().name()));
            case DEVICE_REMOVED -> new DeviceRemovedEventAvro(event.getDeviceRemoved().getId());
            case SCENARIO_ADDED -> scenarioAdded(event.getScenarioAdded());
            case SCENARIO_REMOVED -> new ScenarioRemovedEventAvro(event.getScenarioRemoved().getName());
            case PAYLOAD_NOT_SET -> throw new IllegalArgumentException(
                    "Не задан тип события хаба " + event.getHubId());
        };
    }

    private ScenarioAddedEventAvro scenarioAdded(ScenarioAddedEventProto scenario) {
        return ScenarioAddedEventAvro.newBuilder()
                .setName(scenario.getName())
                .setConditions(scenario.getConditionList().stream().map(this::condition).toList())
                .setActions(scenario.getActionList().stream().map(this::action).toList())
                .build();
    }

    private ScenarioConditionAvro condition(ScenarioConditionProto condition) {
        Object value = switch (condition.getValueCase()) {
            case BOOL_VALUE -> condition.getBoolValue();
            case INT_VALUE -> condition.getIntValue();
            case VALUE_NOT_SET -> null;
        };
        return ScenarioConditionAvro.newBuilder()
                .setSensorId(condition.getSensorId())
                .setType(ConditionTypeAvro.valueOf(condition.getType().name()))
                .setOperation(ConditionOperationAvro.valueOf(condition.getOperation().name()))
                .setValue(value)
                .build();
    }

    private DeviceActionAvro action(DeviceActionProto action) {
        return DeviceActionAvro.newBuilder()
                .setSensorId(action.getSensorId())
                .setType(ActionTypeAvro.valueOf(action.getType().name()))
                .setValue(action.hasValue() ? action.getValue() : null)
                .build();
    }

    private Instant toInstant(Timestamp timestamp) {
        if (timestamp == null) {
            return Instant.now();
        }
        return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
    }
}
