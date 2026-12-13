package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.telemetry.analyzer.entity.Action;
import ru.yandex.practicum.telemetry.analyzer.entity.ActionType;
import ru.yandex.practicum.telemetry.analyzer.entity.Condition;
import ru.yandex.practicum.telemetry.analyzer.entity.ConditionOperation;
import ru.yandex.practicum.telemetry.analyzer.entity.ConditionType;
import ru.yandex.practicum.telemetry.analyzer.entity.Scenario;
import ru.yandex.practicum.telemetry.analyzer.entity.Sensor;
import ru.yandex.practicum.telemetry.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.SensorRepository;

@Slf4j
@Service
@RequiredArgsConstructor
public class HubEventService {
    private final SensorRepository sensorRepository;
    private final ScenarioRepository scenarioRepository;

    @Transactional
    public void handle(HubEventAvro event) {
        Object payload = event.getPayload();
        switch (payload) {
            case DeviceAddedEventAvro deviceAdded -> addDevice(event.getHubId(), deviceAdded);
            case DeviceRemovedEventAvro deviceRemoved -> removeDevice(event.getHubId(), deviceRemoved);
            case ScenarioAddedEventAvro scenarioAdded -> saveScenario(event.getHubId(), scenarioAdded);
            case ScenarioRemovedEventAvro scenarioRemoved -> removeScenario(event.getHubId(), scenarioRemoved);
            default -> throw new IllegalArgumentException("Unsupported hub event payload: " + payload);
        }
    }

    private void addDevice(String hubId, DeviceAddedEventAvro event) {
        sensorRepository.findById(event.getId()).ifPresentOrElse(existing -> {
            if (!existing.getHubId().equals(hubId)) {
                throw new IllegalStateException("Sensor %s already belongs to hub %s".formatted(
                        event.getId(), existing.getHubId()));
            }
            log.debug("Sensor {} is already registered in hub {}", event.getId(), hubId);
        }, () -> {
            sensorRepository.save(new Sensor(event.getId(), hubId));
            log.info("Registered sensor {} in hub {}", event.getId(), hubId);
        });
    }

    private void removeDevice(String hubId, DeviceRemovedEventAvro event) {
        sensorRepository.findByIdAndHubId(event.getId(), hubId).ifPresent(sensor -> {
            scenarioRepository.findByHubId(hubId).forEach(scenario -> {
                scenario.getConditions().keySet().removeIf(item -> item.getId().equals(sensor.getId()));
                scenario.getActions().keySet().removeIf(item -> item.getId().equals(sensor.getId()));
            });
            scenarioRepository.flush();
            sensorRepository.delete(sensor);
            log.info("Removed sensor {} from hub {}", event.getId(), hubId);
        });
    }

    private void saveScenario(String hubId, ScenarioAddedEventAvro event) {
        scenarioRepository.findByHubIdAndName(hubId, event.getName()).ifPresent(existing -> {
            scenarioRepository.delete(existing);
            scenarioRepository.flush();
        });

        Scenario scenario = new Scenario(hubId, event.getName());
        for (ScenarioConditionAvro item : event.getConditions()) {
            Sensor sensor = getSensor(hubId, item.getSensorId());
            Condition condition = new Condition(
                    ConditionType.valueOf(item.getType().name()),
                    ConditionOperation.valueOf(item.getOperation().name()),
                    toInteger(item.getValue())
            );
            scenario.getConditions().put(sensor, condition);
        }
        event.getActions().forEach(item -> {
            Sensor sensor = getSensor(hubId, item.getSensorId());
            Action action = new Action(ActionType.valueOf(item.getType().name()), item.getValue());
            scenario.getActions().put(sensor, action);
        });

        scenarioRepository.save(scenario);
        log.info("Saved scenario {} for hub {}", event.getName(), hubId);
    }

    private void removeScenario(String hubId, ScenarioRemovedEventAvro event) {
        scenarioRepository.findByHubIdAndName(hubId, event.getName()).ifPresent(scenario -> {
            scenarioRepository.delete(scenario);
            log.info("Removed scenario {} from hub {}", event.getName(), hubId);
        });
    }

    private Sensor getSensor(String hubId, String sensorId) {
        return sensorRepository.findByIdAndHubId(sensorId, hubId)
                .orElseThrow(() -> new IllegalArgumentException(
                        "Sensor %s is not registered in hub %s".formatted(sensorId, hubId)));
    }

    private Integer toInteger(Object value) {
        if (value instanceof Boolean booleanValue) {
            return booleanValue ? 1 : 0;
        }
        return (Integer) value;
    }
}
