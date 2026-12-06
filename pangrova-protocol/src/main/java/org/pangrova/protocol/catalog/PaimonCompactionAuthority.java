package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.TableVersionToken;

import java.util.Objects;
import java.util.UUID;

/**
 * Internal admission port of the existing Paimon catalog for retained maintenance.
 * Inspecting the live source does not reserve objects, grant a physical write,
 * retain a snapshot after this call, or publish a new catalog pointer.
 */
@Internal
public interface PaimonCompactionAuthority {
    /** Exposes this private authority from the catalog assembly. */
    interface Provider {
        PaimonCompactionAuthority paimonCompactionAuthority();
    }

    /** Observe the exact retained head under the original RUNNING maintenance lease. */
    Admission inspect(SourceTableKey key, String principal, ConnectorMaintenanceRun run);

    /** Re-observe the original accepted source under the same live maintenance run.
     * The returned historical source supplies no retained read or write permission.
     */
    Admission reopen(SourceTableKey key, String principal, ConnectorMaintenanceRun run);

    /** Compare only the observed accepted publication; never a mutable filesystem latest snapshot. */
    static TableVersionToken version(PaimonRetainedPublication publication) {
        return TableVersionToken.of("PAIMON", publication.reference().readIdentity(),
                publication.requestSha256(), publication.membershipSha256(),
                Long.toString(publication.memberCount()));
    }

    /**
     * Extract only the indexed immutable publication locator from the format-owned token.
     * The authority must reconstruct and compare the entire token against accepted evidence.
     */
    static UUID retainedRevision(String version) {
        String[] parts = version.split(":", -1);
        if (parts.length != 6) {
            throw new IllegalArgumentException("Expected an exact retained Paimon maintenance token");
        }
        return PaimonRetainedPublication.Reference.revisionFromReadIdentity(
                String.join(":", parts[0], parts[1], parts[2]));
    }

    /**
     * A transaction-local observation returned by the host. It is not a durable
     * owner or worker task authorization; those require separate admission and receipts.
     */
    record Admission(SourceTableKey key, String principal, ConnectorMaintenanceRun run,
            PaimonAcceptedRequest source, PaimonInitialSchema seed, SourceCatalogDeclaration declaration) {
        /** Verifies the exact accepted source identity before returning the observation. */
        public Admission {
            Objects.requireNonNull(key);
            Objects.requireNonNull(principal);
            Objects.requireNonNull(run);
            Objects.requireNonNull(source);
            Objects.requireNonNull(seed);
            Objects.requireNonNull(declaration);
            var publication = source.accepted();
            var root = publication.root();
            if (!key.tenant().equals(root.tenant()) || !key.table().schema().equals(root.schema())
                    || !key.table().table().equals(root.table())
                    || !declaration.deployment().equals(root.deployment())
                    || !"paimon".equals(declaration.provider())
                    || !"pangrova".equals(declaration.properties().get("metastore"))
                    || !seed.fingerprint().equals(root.schemaFingerprint())
                    || !version(publication).token().equals(run.versionBefore())) {
                throw new IllegalArgumentException("Paimon compaction admission differs from the retained head");
            }
        }

        /** The exact accepted source and original immutable SDK request form one observation. */
        public PaimonRetainedPublication publication() {
            return source.accepted();
        }
    }
}
