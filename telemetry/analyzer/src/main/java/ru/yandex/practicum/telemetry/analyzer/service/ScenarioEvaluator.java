package ru.yandex.practicum.telemetry.analyzer.service;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;
import ru.yandex.practicum.telemetry.analyzer.entity.Condition;
import ru.yandex.practicum.telemetry.analyzer.entity.Scenario;
import ru.yandex.practicum.telemetry.analyzer.entity.Sensor;

import java.util.Map;

@Component
public class ScenarioEvaluator {
    public boolean matches(Scenario scenario, SensorsSnapshotAvro snapshot) {
        Map<String, SensorStateAvro> sensorStates = snapshot.getSensorsState();
        return !scenario.getConditions().isEmpty()
                && scenario.getConditions().entrySet().stream()
                .allMatch(entry -> matches(entry.getKey(), entry.getValue(), sensorStates));
    }

    private boolean matches(Sensor sensor, Condition condition, Map<String, SensorStateAvro> sensorStates) {
        SensorStateAvro state = sensorStates.get(sensor.getId());
        Integer actualValue = state == null ? null : readValue(condition.getType().name(), state.getData());
        Integer expectedValue = condition.getValue();
        if (actualValue == null || expectedValue == null) {
            return false;
        }
        int comparison = Integer.compare(actualValue, expectedValue);
        return switch (condition.getOperation()) {
            case EQUALS -> comparison == 0;
            case GREATER_THAN -> comparison > 0;
            case LOWER_THAN -> comparison < 0;
        };
    }

    private Integer readValue(String conditionType, Object sensorState) {
        return switch (conditionType) {
            case "MOTION" -> sensorState instanceof MotionSensorAvro motion
                    ? booleanToInteger(motion.getMotion()) : null;
            case "LUMINOSITY" -> sensorState instanceof LightSensorAvro light
                    ? light.getLuminosity() : null;
            case "SWITCH" -> sensorState instanceof SwitchSensorAvro switchSensor
                    ? booleanToInteger(switchSensor.getState()) : null;
            case "TEMPERATURE" -> readTemperature(sensorState);
            case "CO2LEVEL" -> sensorState instanceof ClimateSensorAvro climate
                    ? climate.getCo2Level() : null;
            case "HUMIDITY" -> sensorState instanceof ClimateSensorAvro climate
                    ? climate.getHumidity() : null;
            default -> null;
        };
    }

    private Integer readTemperature(Object sensorState) {
        return switch (sensorState) {
            case ClimateSensorAvro climate -> climate.getTemperatureC();
            case TemperatureSensorAvro temperature -> temperature.getTemperatureC();
            case null, default -> null;
        };
    }

    private int booleanToInteger(boolean value) {
        return value ? 1 : 0;
    }
}
