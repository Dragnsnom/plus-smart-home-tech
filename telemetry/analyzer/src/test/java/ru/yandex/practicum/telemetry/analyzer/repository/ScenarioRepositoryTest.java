package ru.yandex.practicum.telemetry.analyzer.repository;

import jakarta.persistence.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import ru.yandex.practicum.telemetry.analyzer.entity.Action;
import ru.yandex.practicum.telemetry.analyzer.entity.ActionType;
import ru.yandex.practicum.telemetry.analyzer.entity.Condition;
import ru.yandex.practicum.telemetry.analyzer.entity.ConditionOperation;
import ru.yandex.practicum.telemetry.analyzer.entity.ConditionType;
import ru.yandex.practicum.telemetry.analyzer.entity.Scenario;
import ru.yandex.practicum.telemetry.analyzer.entity.Sensor;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@DataJpaTest(properties = {
        "spring.sql.init.mode=never",
        "spring.jpa.hibernate.ddl-auto=create-drop"
})
class ScenarioRepositoryTest {
    @Autowired
    private SensorRepository sensorRepository;
    @Autowired
    private ScenarioRepository scenarioRepository;
    @Autowired
    private EntityManager entityManager;

    @Test
    void shouldLoadConditionsAndActionsWithScenario() {
        Sensor sensor = sensorRepository.save(new Sensor("sensor-1", "hub-1"));
        Scenario scenario = new Scenario("hub-1", "scenario-1");
        scenario.getConditions().put(sensor,
                new Condition(ConditionType.TEMPERATURE, ConditionOperation.GREATER_THAN, 20));
        scenario.getActions().put(sensor, new Action(ActionType.SET_VALUE, 22));
        scenarioRepository.saveAndFlush(scenario);
        entityManager.clear();

        List<Scenario> result = scenarioRepository.findByHubId("hub-1");

        assertThat(result).hasSize(1);
        Scenario loaded = result.getFirst();
        assertThat(loaded.getConditions()).hasSize(1);
        assertThat(loaded.getActions()).hasSize(1);
        assertThat(loaded.getConditions().keySet().iterator().next().getId()).isEqualTo("sensor-1");
        assertThat(loaded.getConditions().values().iterator().next().getValue()).isEqualTo(20);
        assertThat(loaded.getActions().values().iterator().next().getValue()).isEqualTo(22);
    }
}
