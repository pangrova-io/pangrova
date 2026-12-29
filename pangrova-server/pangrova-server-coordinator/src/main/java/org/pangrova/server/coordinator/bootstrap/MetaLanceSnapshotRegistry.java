package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.client.FileRegistryAuthorityClient;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Registration;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.ExternalSnapshot;
import org.pangrova.persistence.catalog.api.exception.LanceSnapshotConflictException;
import org.pangrova.persistence.catalog.api.source.LanceSnapshotRegistry;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.security.api.exception.AuthorizationDeniedException;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/** One authenticated producer. Meta checks active tenant administration on each read and apply cut. */
record MetaLanceSnapshotRegistry(CoordinatorMetaRuntime runtime, String tenant, String principal)
        implements LanceSnapshotRegistry {

    private static final int MAX_DATASET_URI_BYTES = 8192;

    MetaLanceSnapshotRegistry {
        Objects.requireNonNull(runtime);
        Objects.requireNonNull(tenant);
        Objects.requireNonNull(principal);
    }

    @Override
    public RegisteredSnapshot register(RegisteredSnapshot snapshot) {
        var content = new ExternalSnapshot(tenant, snapshot.datasetUri(), snapshot.version(), snapshot.manifestPath(),
                ByteString.copyFrom(HexFormat.of().parseHex(snapshot.manifestSha256())),
                ByteString.copyFrom(HexFormat.of().parseHex(snapshot.schemaSha256())));
        var operation = SourceFileRegistryIntentCodec.newOperationId();
        var result = MetaFileRegistryCall.invoke(runtime, "declare external snapshot",
                (client, actor, deadline, workflow) -> client.declareSnapshot(actor, principal, content,
                        operation, deadline, workflow));
        if (result instanceof FileRegistryAuthorityClient.Refused<Registration> refusal) {
            if (refusal.reason() == Reason.CONFLICT) {
                throw new LanceSnapshotConflictException("Snapshot version already registered with different content");
            }
            throw refused(refusal.reason());
        }
        return saved(((FileRegistryAuthorityClient.Applied<Registration>) result).value());
    }

    @Override
    public List<RegisteredSnapshot> listByDataset(String datasetUri) {
        return read(datasetUri, OptionalLong.empty());
    }

    @Override
    public Optional<RegisteredSnapshot> find(String datasetUri, long version) {
        if (version <= 0) throw new IllegalArgumentException("Expected a positive snapshot version");
        return read(datasetUri, OptionalLong.of(version)).stream().findFirst();
    }

    private List<RegisteredSnapshot> read(String dataset, OptionalLong version) {
        if (dataset == null || dataset.isBlank() || dataset.indexOf(0) >= 0
                || dataset.getBytes(StandardCharsets.UTF_8).length > MAX_DATASET_URI_BYTES) {
            throw new IllegalArgumentException("Expected a bounded external dataset URI");
        }
        var result = MetaFileRegistryCall.invoke(runtime, "read external snapshots",
                (client, actor, deadline, workflow) -> client.externalSnapshots(tenant, principal,
                        dataset.strip(), version, deadline, workflow));
        if (result instanceof FileRegistryAuthorityClient.Rejected<List<Registration>> rejected) {
            throw refused(rejected.reason());
        }
        var values = ((FileRegistryAuthorityClient.Found<List<Registration>>) result).value();
        return values.stream().map(MetaLanceSnapshotRegistry::saved).toList();
    }

    private static RuntimeException refused(Reason reason) {
        if (reason == Reason.PERMISSION_DENIED) {
            return new AuthorizationDeniedException("Active tenant owner or administrator required");
        }
        return MetaFileRegistryCall.refused("external snapshot declaration", reason);
    }

    private static RegisteredSnapshot saved(Registration registration) {
        var snapshot = registration.snapshot();
        return new RegisteredSnapshot(snapshot.datasetUri(), snapshot.version(), snapshot.manifestPath(),
                HexFormat.of().formatHex(snapshot.manifestSha256().toByteArray()),
                HexFormat.of().formatHex(snapshot.schemaSha256().toByteArray()),
                registration.registeredAt().toEpochMilli());
    }
}
