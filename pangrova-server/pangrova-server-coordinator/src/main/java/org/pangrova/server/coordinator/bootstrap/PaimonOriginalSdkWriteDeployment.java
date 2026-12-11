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
        return new PaimonOriginalSdkWriteRuntime(this, catalogs, new JdbcExecutionAnchorStore(data));
    }
}
