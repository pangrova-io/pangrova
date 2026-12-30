package org.pangrova.testing.integration.e2e.speculation;

import io.grpc.ClientInterceptor;
import io.grpc.InternalConfigurator;
import io.grpc.InternalConfiguratorRegistry;
import io.grpc.ManagedChannelBuilder;

import java.util.List;

/** Test-JVM boot hook only. Each scenario supplies an independent, exactly matched fault, not a new service. */
final class ProcessMutationFaults {
    private ProcessMutationFaults() {}

    static void install(ClientInterceptor... exactInterceptors) {
        var faults = List.of(exactInterceptors);
        if (faults.isEmpty() || InternalConfiguratorRegistry.wasSetConfiguratorsCalled()
                || InternalConfiguratorRegistry.getConfiguratorsCallCountBeforeSet() != 0) {
            throw new IllegalStateException("Expected a new isolated process before opening any role channel");
        }
        InternalConfiguratorRegistry.setConfigurators(List.of(new InternalConfigurator() {
            @Override public void configureChannelBuilder(ManagedChannelBuilder<?> builder) { builder.intercept(faults); }
        }));
    }
}
