package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.indexing.ddl.DurableIndexBuildService.AdmittedIndexOutput;
import org.pangrova.coordinator.indexing.ddl.NativeIndexSubmissionPlanner;
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.storage.NativeIndexArtifactLayout;
import org.pangrova.metastore.client.IndexAuthorityClient;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.source.ExactSourceReadContract;

import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import org.pangrova.coordinator.indexing.ddl.GeneratedAnnIndexInputResolver;

/**
 * Plan from the same decoded SDK split/physical table, original DDL and independently admitted
 * Writer.
 */
final class MetaNativeIndexDdl {
    private MetaNativeIndexDdl() {}

    static IndexAuthorityClient.NativeLaunch plan(
            CoordinatorNativeIndexOutputDeployment writer,
            DdlOwner owner,
            QualifiedTableName table,
            String principal,
            IndexDescriptor index,
            MetaScalarOriginal original,
            Instant created, Optional<GeneratedAnnIndexInputResolver.Held> generated) {
        return forAttempt(writer, IndexAuthorityClient.nativeAttempt(owner), table, principal, index, original, created, generated);
    }
    static IndexAuthorityClient.NativeLaunch forAttempt(CoordinatorNativeIndexOutputDeployment writer,String authorizedAttempt,
            QualifiedTableName table,String principal,IndexDescriptor index,MetaScalarOriginal original,Instant created){
        return forAttempt(writer, authorizedAttempt, table, principal, index, original, created, Optional.empty());
    }

    private static IndexAuthorityClient.NativeLaunch forAttempt(CoordinatorNativeIndexOutputDeployment writer,
            String authorizedAttempt, QualifiedTableName table, String principal, IndexDescriptor index,
            MetaScalarOriginal original, Instant created, Optional<GeneratedAnnIndexInputResolver.Held> generated) {
        if(authorizedAttempt==null||!authorizedAttempt.matches("[a-f0-9]{64}"))throw denied();
        var geometry = writer.geometry();
        writer.proof().requireNativeIndexOutput(geometry.sha256());
        if (!geometry.tenant().equals(index.tenantId()) || writer.enrolledWriters().isEmpty())
            throw denied();
        var selected = original.selection();
        var proof =
                new NativeSourceIdentity(
                        generated.isPresent() ? selected.generatedSourceIdentity() : selected.sourceIdentity(),
                        selected.physicalOwner().orElseThrow().identity());
        var ids = new HashSet<String>();
        var splits =
                original.sources().entrySet().stream()
                        .sorted(Map.Entry.comparingByKey())
                        .map(
                                entry -> {
                                    var split =
                                            CanonicalConnectorSplit.from(entry.getValue().split());
                                    var member = original.data().get(entry.getKey());
                                    if (member == null
                                            || !entry.getKey().equals(member.uri())
                                            || !split.getOpaqueLocation().equals(member.uri())
                                            || !ExactSourceReadContract.require(split)
                                                    .equals(member.revision())) throw denied();
                                    return SnapshotGenerationSplitPlanner.canonicalGenerationSplit(
                                            split, index.buildSnapshotId(), ids);
                                })
                        .toList();
        if (ids.size() != original.data().size()) throw denied();
        var layout = new NativeIndexArtifactLayout(geometry.root());
        var job =
                NativeIndexSubmissionPlanner.prepare(
                        index,
                        table,
                        selected,
                        proof,
                        splits,
                        authorizedAttempt,
                        principal,
                        layout,
                        (tenant, identity) -> {
                            if (!tenant.equals(geometry.tenant())) throw denied();
                            return new AdmittedIndexOutput(
                                    geometry.authorityFor(layout.stagingUri(identity)),
                                    geometry.readBytes(),
                                    geometry.writeBytes());
                        },
                        created, generated);
        // Provider compliance is checked read-only for every frozen metadata/member version.
        // This does not create a second Iceberg pointer, pin tag, or storage authorization.
        var through =
                created.plus(Duration.ofMillis(job.dispatch().taskTimeoutMillis()))
                        .plus(Duration.ofHours(1));
        if (original.protect(through).isBefore(through)) throw denied();
        original.requireCurrent();
        return new IndexAuthorityClient.NativeLaunch(
                original.input().signedRosterSha256().orElseThrow(),
                through,
                MetaGenerationJobs.submission(job.job(), job.dispatch(), job.pages()));
    }

    private static SecurityException denied() {
        return new SecurityException("Unqualified Native index source or Writer deployment");
    }
}
