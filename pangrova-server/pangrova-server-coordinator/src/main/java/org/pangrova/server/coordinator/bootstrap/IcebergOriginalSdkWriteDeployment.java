package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.security.api.secret.SecretResolver;
import javax.sql.DataSource;
import java.util.Optional;
import java.util.function.Function;

import java.nio.file.Path;
import java.util.Objects;
import java.util.function.BiPredicate;

/** Independently qualified private Iceberg original write role; ordinary startup does not install it. */
@Internal
public record IcebergOriginalSdkWriteDeployment(BiPredicate<CatalogExecutionBinding, String> qualification,
        Path drafts, long spoolLimit, boolean cdcQualified) {
    public IcebergOriginalSdkWriteDeployment(BiPredicate<CatalogExecutionBinding, String> qualification,
            Path drafts, long spoolLimit) {
        this(qualification, drafts, spoolLimit, false);
    }

    public IcebergOriginalSdkWriteDeployment {
        Objects.requireNonNull(qualification);
        Objects.requireNonNull(drafts);
        if (!drafts.isAbsolute() || spoolLimit <= 0) {
            throw new IllegalArgumentException("Expected original Iceberg SDK draft bounds");
        }
    }


    /** Install the same explicitly qualified role against its existing host catalog and original journal. */
    public OriginalSdkWriteRuntime open(PluginConnectorHandleFactory plugins, SecretResolver secrets,
            CurrentModelAuthority models, DataSource data, Function<String, Optional<CatalogDescriptor>> catalogs,
            Function<String, Optional<ExecutionAnchor>> currentOwner) {
        return openRuntime(plugins, secrets, models, data, catalogs, currentOwner);
    }

    IcebergOriginalSdkWriteRuntime openRuntime(PluginConnectorHandleFactory plugins, SecretResolver secrets,
            CurrentModelAuthority models, DataSource data, Function<String, Optional<CatalogDescriptor>> catalogs,
            Function<String, Optional<ExecutionAnchor>> currentOwner) {
        return new IcebergOriginalSdkWriteRuntime(this, plugins, secrets, models, data, catalogs, currentOwner);
    }
}
