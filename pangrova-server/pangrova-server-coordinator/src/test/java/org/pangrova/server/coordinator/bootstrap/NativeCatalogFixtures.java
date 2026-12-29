package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.testinfra.ModelAuthorityFixtures;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.persistence.catalog.postgresql.source.JdbcRealtimeEventPublicationAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.RealtimeEventPublicationAuthority;

import javax.sql.DataSource;
import java.util.function.Supplier;

/** Explicit fixture wiring for historical binary join receipts. */
final class NativeCatalogFixtures {
    private NativeCatalogFixtures() {}

    static NativeDatasetAuthorities authorities(DataSource dataSource,
            Supplier<HighAvailabilityCoordinationService> coordination) {
        var models = ModelAuthorityFixtures.models();
        return new NativeDatasetAuthorities() {
            @Override
            public ManagedSourceCatalog catalog(SourceCatalogDeployment deployment, EligibleReads reads) {
                return new JdbcManagedSourceCatalog(dataSource, deployment,
                        id -> WriteCommitComponentFactory.createFencer(coordination.get()).currentAnchor(id),
                        new JdbcExecutionTransactionFence(), models,
                        CoordinatorTableWriteAuthority.create()::requireCurrent,
                        PaimonCompactionAuthority.MowQualification.NONE, reads.logicalRoot(), reads.history(),
                        reads.equality(), reads.mixed(), PaimonCompactionAuthority.DynamicHashQualification.NONE,
                        PaimonCompactionAuthority.LookupMorQualification.NONE);
            }

            @Override
            public RealtimeEventPublicationAuthority eventPublication() {
                return new JdbcRealtimeEventPublicationAuthority(dataSource, models,
                        CoordinatorTableWriteAuthority.create());
            }
        };
    }
}
