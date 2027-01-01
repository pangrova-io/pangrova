package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.exception.AuthorizationDeniedException;

import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Tag("e2e")
class MetaGenerationReaderAuthorityTest {
    @TempDir Path work;

    @Test
    void generatedAnnReaderUsesCurrentRawSourcePermissionAndExactTenant() throws Exception {
        var source = new QualifiedTableName("lake", "raw", "source");
        var target = new QualifiedTableName("lake", "raw", "other");
        var declaration = new WriteDeclarationSnapshot(source, "1".repeat(64), "2".repeat(64), true);
        var read = DeferredAuthorizationScope.raw(source, Set.of("value"), source).permissions().get(0);
        var model = new ModelSnapshot("fixture-model", "fixture-incarnation", 1, "fixture-deployment", "3".repeat(64));
        var producer = new DeferredAuthorizationScope(List.of(read,
                new DeferredAuthorizationScope.TablePermission(source, Set.of(), Privilege.INSERT,
                        AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty())),
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of(model))));
        var endpoint = com.sun.net.httpserver.HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        endpoint.start();
        try (var meta = MetaFileFixture.metadata(work, true)) {
            meta.installManagedLake();
            meta.startControlPlane(endpoint.getAddress().getPort());
            var authority = new MetaGenerationReaderAuthority(meta.runtime());
            assertThatThrownBy(() -> authority.requireReader("tenant-a", "alice", producer, read))
                    .isInstanceOf(AuthorizationDeniedException.class);
            meta.change(true, "TABLE", "source", "reader", "SELECT");
            // Consumer SELECT is independent of producer INSERT. Model measurement is a separate admission.
            var observed = authority.requireReader("tenant-a", "alice", producer, read);
            assertThat(observed.revision()).isEqualTo(meta.authorizationRevision());
            var managed = observedRead(source, Optional.empty(), Optional.empty());
            var append = new DeferredAuthorizationScope(List.of(managed, producer.permissions().get(1)),
                    producer.definitionSnapshot());
            assertThat(authority.requireReader("tenant-a", "alice", append, managed).revision())
                    .isEqualTo(meta.authorizationRevision());
            for (var transformed : List.of(observedRead(source, Optional.of("active"), Optional.empty()),
                    observedRead(source, Optional.empty(), Optional.of("redacted")))) {
                var filtered = new DeferredAuthorizationScope(List.of(transformed, producer.permissions().get(1)),
                        producer.definitionSnapshot());
                assertThatThrownBy(() -> authority.requireReader("tenant-a", "alice", filtered, transformed))
                        .isInstanceOf(AuthorizationDeniedException.class);
            }
            assertThatThrownBy(() -> authority.requireReader("wrong-tenant", "alice", producer, read))
                    .isInstanceOf(AuthorizationDeniedException.class);
            assertThatThrownBy(() -> authority.requireReader("tenant-a", "bob", producer, read))
                    .isInstanceOf(AuthorizationDeniedException.class);
            var foreign = DeferredAuthorizationScope.raw(target, Set.of("value"), target).permissions().get(0);
            assertThatThrownBy(() -> authority.requireReader("tenant-a", "alice", producer, foreign))
                    .isInstanceOf(SecurityException.class);
            meta.change(false, "TABLE", "source", "reader", "SELECT");
            assertThatThrownBy(() -> authority.requireReader("tenant-a", "alice", append, managed))
                    .isInstanceOf(AuthorizationDeniedException.class);
            assertThatThrownBy(() -> authority.requireReader("tenant-a", "alice", producer, read))
                    .isInstanceOf(AuthorizationDeniedException.class);
        } finally {
            endpoint.stop(0);
        }
    }

    private static DeferredAuthorizationScope.TablePermission observedRead(QualifiedTableName source,
            Optional<String> filter, Optional<String> mask) {
        return new DeferredAuthorizationScope.TablePermission(source, Set.of("value"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED,
                new DeferredAuthorizationScope.PolicySnapshot(filter, Map.of("value", mask)));
    }
}
