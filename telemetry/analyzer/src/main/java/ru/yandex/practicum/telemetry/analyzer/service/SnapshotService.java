package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.telemetry.analyzer.entity.Scenario;
import ru.yandex.practicum.telemetry.analyzer.repository.ScenarioRepository;

@Slf4j
@Service
@RequiredArgsConstructor
public class SnapshotService {
    private final ScenarioRepository scenarioRepository;
    private final ScenarioEvaluator scenarioEvaluator;
    private final DeviceActionRequestMapper requestMapper;
    private final HubRouterClient hubRouterClient;

    @Transactional(readOnly = true)
    public void handle(SensorsSnapshotAvro snapshot) {
        scenarioRepository.findByHubId(snapshot.getHubId()).stream()
                .filter(scenario -> scenarioEvaluator.matches(scenario, snapshot))
                .forEach(scenario -> executeScenario(snapshot, scenario));
    }

    private void executeScenario(SensorsSnapshotAvro snapshot, Scenario scenario) {
        log.info("Executing scenario {} for hub {}", scenario.getName(), snapshot.getHubId());
        scenario.getActions().forEach((sensor, action) -> {
            DeviceActionRequest request = requestMapper.map(snapshot.getHubId(), scenario.getName(),
                    sensor.getId(), action, snapshot.getTimestamp());
            hubRouterClient.send(request);
        });
    }
}
