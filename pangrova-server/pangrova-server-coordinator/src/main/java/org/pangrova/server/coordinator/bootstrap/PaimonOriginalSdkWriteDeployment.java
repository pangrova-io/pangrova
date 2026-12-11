package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;

import javax.sql.DataSource;

import java.nio.file.Path;
import java.util.Objects;
import java.util.function.BiPredicate;

/** Explicit trusted deployment role; ordinary startup neither installs nor discovers this qualification. */
@Internal
public record PaimonOriginalSdkWriteDeployment(BiPredicate<CatalogExecutionBinding, String> qualification,
        Path drafts) {
    public PaimonOriginalSdkWriteDeployment {
        Objects.requireNonNull(qualification);
        Objects.requireNonNull(drafts);
        if (!drafts.isAbsolute()) throw new IllegalArgumentException("Expected an owned original SDK draft directory");
    }
    /** Install against the existing durable original query host, never against a caller-selected storage owner. */
    public OriginalSdkWriteRuntime open(PaimonAuthoritativeCatalogFactory catalogs, DataSource data) {
        return openRuntime(catalogs, data);
    }

    PaimonOriginalSdkWriteRuntime openRuntime(PaimonAuthoritativeCatalogFactory catalogs, DataSource data) {
        return new PaimonOriginalSdkWriteRuntime(this, catalogs, new JdbcExecutionAnchorStore(data),
                new org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonRetainedPublications(data));
    }

    /** The same installed role borrows the exact original registered task tracker. */
    public org.pangrova.coordinator.query.task.write.PaimonOriginalReadExchange readExchange(
            OriginalSdkWriteRuntime installed,
            java.util.function.Function<String, org.pangrova.protocol.rest.task.SubmitTaskRequest> tasks,
            java.util.function.Function<String, String> workers) {
        if (!(installed instanceof PaimonOriginalSdkWriteRuntime runtime) || !runtime.owns(this)) {
            throw new IllegalArgumentException("Original read requires the same installed Paimon role");
        }
        return runtime.readExchange(tasks, workers);
    }
}
