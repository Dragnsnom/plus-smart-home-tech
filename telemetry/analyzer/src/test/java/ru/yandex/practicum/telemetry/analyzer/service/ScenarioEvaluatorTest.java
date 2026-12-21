package ru.yandex.practicum.telemetry.analyzer.service;

import org.junit.jupiter.api.Test;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.telemetry.analyzer.entity.Condition;
import ru.yandex.practicum.telemetry.analyzer.entity.ConditionOperation;
import ru.yandex.practicum.telemetry.analyzer.entity.ConditionType;
import ru.yandex.practicum.telemetry.analyzer.entity.Scenario;
import ru.yandex.practicum.telemetry.analyzer.entity.Sensor;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ScenarioEvaluatorTest {
    private final ScenarioEvaluator evaluator = new ScenarioEvaluator();

    @Test
    void shouldMatchOnlyWhenAllConditionsAreTrue() {
        Scenario scenario = new Scenario("hub-1", "climate");
        scenario.getConditions().put(new Sensor("climate-1", "hub-1"),
                new Condition(ConditionType.TEMPERATURE, ConditionOperation.GREATER_THAN, 20));
        scenario.getConditions().put(new Sensor("climate-2", "hub-1"),
                new Condition(ConditionType.HUMIDITY, ConditionOperation.LOWER_THAN, 60));

        assertThat(evaluator.matches(scenario, climateSnapshot(25, 50))).isTrue();
        assertThat(evaluator.matches(scenario, climateSnapshot(25, 70))).isFalse();
    }

    @Test
    void shouldCompareBooleanStateAsOneAndZero() {
        Scenario scenario = new Scenario("hub-1", "switch");
        scenario.getConditions().put(new Sensor("switch-1", "hub-1"),
                new Condition(ConditionType.SWITCH, ConditionOperation.EQUALS, 1));
        SensorsSnapshotAvro snapshot = SensorsSnapshotAvro.newBuilder()
                .setHubId("hub-1")
                .setTimestamp(Instant.now())
                .setSensorsState(Map.of("switch-1", state(new SwitchSensorAvro(true))))
                .build();

        assertThat(evaluator.matches(scenario, snapshot)).isTrue();
    }

    @Test
    void shouldNotMatchMissingSensorOrEmptyConditions() {
        Scenario scenario = new Scenario("hub-1", "missing");
        scenario.getConditions().put(new Sensor("missing", "hub-1"),
                new Condition(ConditionType.TEMPERATURE, ConditionOperation.EQUALS, 20));

        assertThat(evaluator.matches(scenario, climateSnapshot(20, 50))).isFalse();
        assertThat(evaluator.matches(new Scenario("hub-1", "empty"), climateSnapshot(20, 50))).isFalse();
    }

    private SensorsSnapshotAvro climateSnapshot(int temperature, int humidity) {
        Map<String, SensorStateAvro> states = new HashMap<>();
        states.put("climate-1", state(new ClimateSensorAvro(temperature, humidity, 400)));
        states.put("climate-2", state(new ClimateSensorAvro(temperature, humidity, 400)));
        return SensorsSnapshotAvro.newBuilder()
                .setHubId("hub-1")
                .setTimestamp(Instant.now())
                .setSensorsState(states)
                .build();
    }

    private SensorStateAvro state(Object data) {
        return new SensorStateAvro(Instant.now(), data);
    }
}
