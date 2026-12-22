package org.pangrova.connector.runtime.classloader;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.connector.runtime.enums.SharedPackagePolicy;
import org.pangrova.governance.api.enums.LineageDeliveryMode;
import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.governance.api.lineage.LineageBackendFactory;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;
import org.pangrova.protocol.catalog.enums.LanceBlobRetirementState;
import org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind;
import org.pangrova.protocol.catalog.enums.PaimonStageOperation;
import org.pangrova.protocol.catalog.enums.SourceMutationOutputKind;
import org.pangrova.protocol.source.enums.ExactSourceLocatorKind;
import org.pangrova.protocol.source.enums.PhysicalLocatorDomain;
import org.pangrova.streaming.api.source.CdcSourceReader;

import java.lang.reflect.GenericArrayType;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import static org.assertj.core.api.Assertions.assertThat;

/** The actual service ABI and its transitive public value signatures must have one loader identity. */
class SharedContractSignatureTest {
    @TempDir Path directory;

    @Test
    void explicitServiceRootsRetainEveryReachablePublicSignature() throws Exception {
        ClassLoader host = getClass().getClassLoader();
        var audit = new SignatureAudit();
        for (String name : SharedPackagePolicy.SPI_TYPES) {
            audit.type(host.loadClass(name), name);
        }
        for (Class<?> root : List.of(ConnectorFactory.class, Connector.class,
                LineageBackendFactory.class, CdcSourceReader.class)) {
            audit.type(root, root.getName());
        }
        assertThat(audit.missing).isEmpty();
        assertThat(audit.classes).contains(PaimonAcceptedRequestKind.class, LineageDeliveryMode.class,
                LineageEventType.class);
        // A private provider's copy of a shared type is never required for
        // resolution. The host supplies every reachable Pangrova ABI type.
        try (var plugin = new PluginClassLoader("service-signatures", new URL[0],
                host, SharedPackagePolicy.NARROW.resolveSharedPackages(null))) {
            for (Class<?> type : audit.classes) {
                assertThat(plugin.loadClass(type.getName())).isSameAs(type);
            }
        }
    }

    @Test
    void canonicalProtocolEnumsAndLineageValuesUseHostIdentityEvenWithPrivateCopies() throws Exception {
        List<Class<?>> enums = List.of(CatalogWriteObjectState.class, IcebergPublicationOperation.class,
                LanceBlobRetirementState.class, PaimonAcceptedRequestKind.class, PaimonStageOperation.class,
                SourceMutationOutputKind.class, ExactSourceLocatorKind.class, PhysicalLocatorDomain.class,
                LineageDeliveryMode.class, LineageEventType.class);
        Path jar = directory.resolve("enum-contracts.jar");
        try (var output = new JarOutputStream(Files.newOutputStream(jar))) {
            for (Class<?> type : enums) {
                String resource = type.getName().replace('.', '/') + ".class";
                output.putNextEntry(new JarEntry(resource));
                try (var source = java.util.Objects.requireNonNull(type.getClassLoader().getResourceAsStream(resource))) {
                    source.transferTo(output);
                }
                output.closeEntry();
            }
        }
        try (var plugin = new PluginClassLoader("enum-contracts", new URL[]{jar.toUri().toURL()},
                getClass().getClassLoader(), SharedPackagePolicy.NARROW.resolveSharedPackages(null))) {
            for (Class<?> type : enums) {
                Class<?> selected = plugin.loadClass(type.getName());
                assertThat(selected).isSameAs(type);
                assertThat(selected.getEnumConstants()[0]).isSameAs(type.getEnumConstants()[0]);
            }
        }
    }

    private static final class SignatureAudit {
        private final Set<Class<?>> classes = new HashSet<>();
        private final Set<Type> visited = new HashSet<>();
        private final Set<String> missing = new TreeSet<>();

        void type(Type type, String owner) {
            if (type == null || !visited.add(type)) return;
            if (type instanceof Class<?> clazz) {
                if (clazz.isArray()) {
                    type(clazz.getComponentType(), owner);
                    return;
                }
                if (!clazz.getName().startsWith("org.pangrova.")) return;
                String name = clazz.getName();
                int nested = name.indexOf('$');
                String root = nested < 0 ? name : name.substring(0, nested);
                boolean shared = SharedPackagePolicy.SPI_TYPES.contains(root)
                        || SharedPackagePolicy.SPI_PACKAGES.stream().anyMatch(prefix -> name.startsWith(prefix + "."));
                if (!shared) {
                    missing.add(owner + " -> " + name);
                    return;
                }
                signatures(clazz);
            } else if (type instanceof ParameterizedType parameterized) {
                type(parameterized.getRawType(), owner);
                type(parameterized.getOwnerType(), owner);
                types(owner, parameterized.getActualTypeArguments());
            } else if (type instanceof GenericArrayType array) {
                type(array.getGenericComponentType(), owner);
            } else if (type instanceof WildcardType wildcard) {
                types(owner, wildcard.getUpperBounds());
                types(owner, wildcard.getLowerBounds());
            } else if (type instanceof TypeVariable<?> variable) {
                types(owner, variable.getBounds());
            }
        }

        private void types(String owner, Type... values) {
            for (Type value : values) type(value, owner);
        }

        private static boolean api(int modifiers) {
            return Modifier.isPublic(modifiers) || Modifier.isProtected(modifiers);
        }

        private void signatures(Class<?> clazz) {
            if (!classes.add(clazz)) return;
            String owner = clazz.getName();
            type(clazz.getGenericSuperclass(), owner);
            types(owner, clazz.getGenericInterfaces());
            types(owner, clazz.getTypeParameters());
            for (var method : clazz.getDeclaredMethods()) {
                if (!api(method.getModifiers())) continue;
                String member = owner + "." + method.getName();
                type(method.getGenericReturnType(), member);
                types(member, method.getGenericParameterTypes());
                types(member, method.getGenericExceptionTypes());
                types(member, method.getTypeParameters());
            }
            for (var constructor : clazz.getDeclaredConstructors()) {
                if (!api(constructor.getModifiers())) continue;
                types(owner, constructor.getGenericParameterTypes());
                types(owner, constructor.getGenericExceptionTypes());
                types(owner, constructor.getTypeParameters());
            }
            for (var field : clazz.getDeclaredFields()) {
                if (api(field.getModifiers())) type(field.getGenericType(), owner + "." + field.getName());
            }
            if (clazz.isRecord()) {
                for (var component : clazz.getRecordComponents()) {
                    type(component.getGenericType(), owner + "." + component.getName());
                }
            }
            for (var nested : clazz.getDeclaredClasses()) {
                if (api(nested.getModifiers())) type(nested, owner);
            }
        }
    }
}
