package org.pangrova.transport.client.schema;

import org.junit.jupiter.api.Test;
import org.pangrova.transport.client.schema.enums.VectorElementType;

import java.net.URL;
import java.net.URLClassLoader;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises only the neutral user-facing result schema contracts, without a transport runtime. */
class ResultSchemaContractClasspathTest {
    @Test
    void logicalSchemaContractsLinkWithoutArrowOrEngineImplementation() throws Exception {
        URL module = ColumnDescriptor.class.getProtectionDomain().getCodeSource().getLocation();
        try (var loader = new URLClassLoader(new URL[] {module}, ClassLoader.getPlatformClassLoader())) {
            for (Class<?> contract : List.of(ColumnDescriptor.class, VectorDeclaration.class, VectorElementType.class)) {
                Class<?> isolated = Class.forName(contract.getName(), true, loader);
                assertThat(isolated.getClassLoader()).isSameAs(loader);
                isolated.getGenericSuperclass();
                isolated.getGenericInterfaces();
                isolated.getRecordComponents();
                for (var method : isolated.getDeclaredMethods()) {
                    method.getGenericReturnType();
                    method.getGenericParameterTypes();
                }
                for (var constructor : isolated.getDeclaredConstructors()) {
                    constructor.getGenericParameterTypes();
                }
                for (var field : isolated.getDeclaredFields()) {
                    field.getGenericType();
                }
            }
            for (String implementation : List.of("org.apache.arrow.vector.VectorSchemaRoot",
                    "org.apache.arrow.flight.FlightClient", "org.pangrova.types.Type",
                    "org.pangrova.protocol.v2.CapabilityInventory", "org.pangrova.worker.task.TaskLifecycleManager")) {
                assertThatThrownBy(() -> loader.loadClass(implementation)).isInstanceOf(ClassNotFoundException.class);
            }
        }
    }
}
