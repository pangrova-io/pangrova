package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.ai.control.model.AiModelRegistry;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.task.AlterAiModelTask;
import org.pangrova.coordinator.query.execution.dispatch.task.CreateAiModelTask;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.parser.api.ast.statement.AlterAiModelStatement;
import org.pangrova.parser.api.ast.statement.CreateAiModelStatement;
import org.pangrova.scheduler.placement.ExactModelResolver;

import java.util.Objects;

/** Registers one production SQL catalog/admission path for native AI models. */
public final class AiModelTaskRegistrar {

    private AiModelTaskRegistrar() {}

    /** Registers native AI model metadata tasks with the execution factory. */
    public static void register(
            MetadataExecutionFactory factory,
            AiModelRegistry registry,
            WorkerManager workers) {
        Objects.requireNonNull(factory, "factory must not be null");
        Objects.requireNonNull(registry, "registry must not be null");
        Objects.requireNonNull(workers, "workers must not be null");
        factory.registerTask(CreateAiModelStatement.class,
                new CreateAiModelTask(registry,
                        (model, capability) -> ExactModelResolver.resolve(
                                workers.getActiveWorkers().stream()
                                        .map(org.pangrova.coordinator.worker.WorkerInfo::capabilityInventory)
                                        .toList(),
                                model, capability)));
        factory.registerTask(AlterAiModelStatement.class,
                new AlterAiModelTask(registry,
                        (model, capability) -> ExactModelResolver.resolve(
                                workers.getActiveWorkers().stream()
                                        .map(org.pangrova.coordinator.worker.WorkerInfo::capabilityInventory)
                                        .toList(),
                                model, capability)));
    }
}
