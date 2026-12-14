/*

 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.coordinator.feature;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.DatasetPhysicalLocator;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.substrait.CompiledScanSchemas;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskKind;
import io.substrait.proto.NamedStruct;
import com.google.protobuf.InvalidProtocolBufferException;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Optional;
import java.util.function.Consumer;

/** Exact, bounded serving inputs for protected relational export. Ordered outputs are NOT input row unions. */
final class RetainedTrainingExportSources {
    private RetainedTrainingExportSources() {}

    @FunctionalInterface
    interface PaimonPublicationReader {
        ConnectorReadSelection inspect(Runnable checkpoint, Consumer<PaimonRetainedFileRead> visitor);
    }

    record Member(DatasetSourceHold hold, ConnectorSession session, RetainedCatalogDeployment deployment,
            Optional<PaimonPublicationReader> authoritative) {
        Member(DatasetSourceHold hold, ConnectorSession session, RetainedCatalogDeployment deployment) {
            this(hold, session, deployment, Optional.empty());
        }
    }

    static Selection plan(String tenant, String principal, AuthorizedRelation relation, List<Member> members,
            SnapshotGenerationSplitPlanner splitPlanner) {
        var scans = new LinkedHashMap<String, SplitSourceDescriptor>();
        for (var scan : relation.sources()) {
            if (scans.putIfAbsent(scan.qualifiedName(), scan) != null) {
                throw invalid("Several scans of one retained source require distinct occurrence proof");
            }
        }
        var expected = members.stream().map(member -> member.hold().source().id()).toList();
        if (Set.copyOf(expected).size() != expected.size() || !scans.keySet().equals(Set.copyOf(expected))
                || !scans.keySet().equals(relation.sourceSchemaNames())) {
            throw invalid("Training export differs from its exact set of compiled retained inputs");
        }
        validateMembers(tenant, principal, relation, members, scans);
        requireStageOccurrences(relation, scans.keySet());
        var splits = new LinkedHashMap<String, List<GenerationSplit>>();
        var snapshots = new LinkedHashMap<String, String>();
        var digest = Sha256Digests.sha256();
        var budget = SnapshotGenerationSplitPlanner.selectedBudget();
        int remaining = budget.remainingSplits();
        for (var member : members) {
            var hold = member.hold();
            var source = hold.source();
            var scan = scans.get(source.id());
            var name = new QualifiedTableName(scan.catalogName(), scan.schemaName(), scan.tableName());
            var sourceBudget = budget.forSource(remaining, budget.fileGranularity());
            var selected = scan.readBinding().orElseThrow();
            var parts = member.authoritative().isPresent()
                    ? enumeratePaimon(member, selected, sourceBudget)
                    : splitPlanner.enumerateSelected(name, source.snapshot(), member.session(), selected,
                            member.deployment(), sourceBudget);
            remaining = Math.subtractExact(remaining, parts.size());
            snapshots.put(source.id(), source.snapshot());
            splits.put(source.id(), parts);
            for (String identity : List.of(source.id(), source.snapshot(), source.uuid(), source.location(),
                    source.schemaFingerprint(), hold.readIdentity(), hold.catalogSha256())) {
                Sha256Digests.updateUtf8Frame(digest, identity);
            }
        }
        return new Selection(Map.copyOf(splits), Map.copyOf(snapshots),
                members.size() == 1 ? "" : HexFormat.of().formatHex(digest.digest()));
    }

    private static void validateMembers(String tenant, String principal, AuthorizedRelation relation,
            List<Member> members, Map<String, SplitSourceDescriptor> scans) {
        // Check the entire protected scope before the first connector is allowed to enumerate.
        for (var member : members) {
            var hold = member.hold();
            var id = hold.source().id();
            if (!principal.equals(member.session().getUser())
                    || !tenant.equals(member.session().getProperties().get("tenant_id"))
                    || member.deployment().descriptor().deploymentUse() != CatalogDeploymentUse.SERVING
                    || !member.deployment().fingerprint().equals(hold.catalogSha256())) {
                throw invalid("Retained export requires its principal, tenant and exact serving deployment");
            }
            DatasetSelectedSourceEvidence.requireSelection(hold, scans.get(id), relation.requireSourceSchema(id));
            if (ConnectorFormat.PAIMON.formatName().equals(hold.source().format())
                    != member.authoritative().isPresent()) {
                throw invalid("Exact Paimon export requires its authoritative retained publication reader");
            }
            if (member.authoritative().isPresent()) {
                if (members.size() < 2) throw invalid("Paimon export requires a retained source vector");
                TrainingDatasetSourceRetention.requireServingPaimon(member.deployment());
            }
        }
    }

    private static List<GenerationSplit> enumeratePaimon(Member member, ConnectorReadSelection selected,
            SplitPlanningBudget budget) {
        var splits = new ArrayList<GenerationSplit>();
        var objects = new HashSet<String>();
        Runnable checkpoint = () -> {
            budget.check(splits.size());
            member.deployment().verifyCurrent();
        };
        checkpoint.run();
        var actual = member.authoritative().orElseThrow().inspect(checkpoint, file -> {
            budget.check((long) splits.size() + 1);
            var split = file.submissionSplit();
            DatasetSelectedSourceEvidence.requireSplit(member.hold(), split);
            int encodedBytes = split.getSerializedSize();
            if (budget.encodedMetadata().reserve(encodedBytes) != encodedBytes) {
                throw invalid("Retained Paimon export exceeds its shared encoded metadata budget");
            }
            splits.add(SnapshotGenerationSplitPlanner.canonicalGenerationSplit(
                    split, member.hold().source().snapshot(), objects));
        });
        DatasetRetainedSourceAuthority.requirePaimonSelection(actual, selected);
        checkpoint.run();
        return List.copyOf(splits);
    }

    /**
     * Verifies actual named ReadRel occurrences rather than only the deduplicated connector descriptors.
     * The already-frozen graph and allocation commit to these wire reads; repeated occurrences still
     * share their original selected source inventory, not independent input privileges or row ranges.
     */
    static void requireStageOccurrences(AuthorizedRelation relation, Set<String> expectedSources) {
        var schemas = new HashMap<String, NamedStruct>();
        for (String source : expectedSources) {
            try {
                schemas.put(source, NamedStruct.parseFrom(relation.requireSourceSchema(source)));
            } catch (InvalidProtocolBufferException failure) {
                throw invalid("Retained export has an invalid compiled source schema");
            }
        }
        var observedSources = new HashSet<String>();
        for (var stage : relation.stageGraph().stages()) {
            var declared = new HashSet<String>();
            stage.sources().forEach(source -> declared.add(source.qualifiedName()));
            var actual = new HashSet<String>();
            for (var occurrence : CompiledScanSchemas.occurrences(stage.serializedPlan().planBytes())) {
                String source = occurrence.sourceId();
                if (!occurrence.read().getBaseSchema().equals(schemas.get(source))) {
                    throw invalid("Retained export stage read of " + source
                            + " differs from its selected source schema");
                }
                actual.add(source);
            }
            if (!actual.equals(declared)) {
                throw invalid("Retained export stage reads differ from its declared source allocation");
            }
            observedSources.addAll(actual);
        }
        if (!observedSources.equals(expectedSources)) {
            throw invalid("Retained export stage occurrences differ from the complete source vector");
        }
    }

    /** Public materialized dispatch must not silently fall back to an ordinary current-object scan. */
    static void requireExactPublicReaders(String tenant, List<Member> members, Selection selected) {
        for (var member : members) {
            var hold = member.hold();
            var source = hold.source();
            for (var generation : selected.splits().get(source.id())) {
                try {
                    var split = DataSplit.parseFrom(generation.canonicalSplitBytes());
                    DatasetSelectedSourceEvidence.requireSplit(hold, split);
                    switch (ExactSourceReadContract.locatorKind(source.format())) {
                        case OBJECT_REVISION -> {
                            ExactSourceReadContract.requireTaskReaderSupported(split, TaskKind.TASK_KIND_READ);
                            if (!ExactSourceReadContract.publicationRoot(split).filter(source.location()::equals)
                                    .isPresent() || ExactSourceReadContract.require(split).provider()
                                            != org.pangrova.common.enums.StorageType.S3) {
                                throw invalid("Public retained reader lacks its exact S3 object publication");
                            }
                        }
                        case MANIFEST_PARTITION -> {
                            var partition = split.getFileDetail().getScanPartition();
                            var proof = SourceSnapshotCodec.publication(
                                    partition.getAcceptedSnapshot(), split.getCatalog());
                            // This is the selected immutable metadata; the original provider scope is
                            // independently reopened by the existing receipt planner before task admission.
                            DatasetPhysicalLocator.requireHeldPartition(
                                    tenant, hold, proof.exactRevisionScopeSha256(), split);
                        }
                        default -> throw invalid("Public retained source has no exact reader");
                    }
                } catch (InvalidProtocolBufferException failure) {
                    throw invalid("Public retained reader lacks its canonical split receipt");
                }
            }
        }
    }

    record Selection(Map<String, List<GenerationSplit>> splits, Map<String, String> snapshots,
            String vectorIdentity) {
        static Selection single(QualifiedTableName source, String snapshot, List<GenerationSplit> splits) {
            return new Selection(Map.of(source.toString(), splits), Map.of(source.toString(), snapshot), "");
        }
    }

    private static PangrovaException invalid(String reason) {
        return new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE, reason);
    }
}
