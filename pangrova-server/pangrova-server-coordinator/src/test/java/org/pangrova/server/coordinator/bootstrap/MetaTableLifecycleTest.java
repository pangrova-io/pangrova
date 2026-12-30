package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.security.api.exception.AuthorizationDeniedException;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaTableLifecycleTest {
    @Test
    void resolvesAgainstTheSourceAndKeepsQuotedComponentsIntact() {
        var source = new QualifiedTableName("lake", "raw", "events");
        assertThat(MetaTableLifecycle.renameTarget(source, List.of("other.name")))
                .isEqualTo(new QualifiedTableName("lake", "raw", "other.name"));
        assertThat(MetaTableLifecycle.renameTarget(source, List.of("archive", "events")))
                .isEqualTo(new QualifiedTableName("lake", "archive", "events"));
        assertThatThrownBy(() -> MetaTableLifecycle.renameTarget(source, List.of("foreign", "raw", "events")))
                .isInstanceOf(PangrovaException.class);
        assertThatThrownBy(() -> MetaTableLifecycle.renameTarget(source, List.of("events")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MetaTableLifecycle.renameTarget(source, List.of(InternalNamespace.SCHEMA_NAME, "t")))
                .isInstanceOf(AuthorizationDeniedException.class);
    }
}
