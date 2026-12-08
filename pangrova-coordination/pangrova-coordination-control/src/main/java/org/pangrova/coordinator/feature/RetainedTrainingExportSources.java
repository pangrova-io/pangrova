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

import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;

import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Exact, bounded serving inputs for protected relational export. Ordered outputs are NOT input row unions. */
final class RetainedTrainingExportSources {
    private RetainedTrainingExportSources() {}

    record Member(DatasetSourceHold hold, ConnectorSession session, RetainedCatalogDeployment deployment) {}

    static Selection plan(String tenant, String principal, AuthorizedRelation relation, List<Member> members,
            SnapshotGenerationSplitPlanner splitPlanner, CatalogRegistry catalogs, String outputRoot,
            boolean privateMaterialized) {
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
        }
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
            var parts = splitPlanner.enumerateSelected(name, source.snapshot(), member.session(),
                    scan.readBinding().orElseThrow(), member.deployment(),
                    budget.forSource(remaining, budget.fileGranularity()));
            remaining = Math.subtractExact(remaining, parts.size());
            snapshots.put(source.id(), source.snapshot());
            splits.put(source.id(), parts);
            for (String identity : List.of(source.id(), source.snapshot(), source.uuid(), source.location(),
                    source.schemaFingerprint(), hold.readIdentity(), hold.catalogSha256())) {
                Sha256Digests.updateUtf8Frame(digest, identity);
            }
        }
        var primary = members.get(0);
        var scan = scans.get(primary.hold().source().id());
        var storage = TrainingDatasetStorageAuthority.bind(catalogs,
                new QualifiedTableName(scan.catalogName(), scan.schemaName(), scan.tableName()),
                primary.session(), outputRoot, privateMaterialized);
        requireStorageDeployment(storage, primary.deployment());
        return new Selection(Map.copyOf(splits), Map.copyOf(snapshots), storage,
                members.size() == 1 ? "" : HexFormat.of().formatHex(digest.digest()));
    }

    record Selection(Map<String, List<GenerationSplit>> splits, Map<String, String> snapshots,
            ArtifactStorageAuthority storageScope, String vectorIdentity) {
        static Selection single(QualifiedTableName source, String snapshot, List<GenerationSplit> splits,
                ArtifactStorageAuthority storageScope) {
            return new Selection(Map.of(source.toString(), splits), Map.of(source.toString(), snapshot),
                    storageScope, "");
        }
    }

    static void requireStorageDeployment(ArtifactStorageAuthority storage,
            RetainedCatalogDeployment deployment) {
        if (!deployment.fingerprint().equals(Sha256Digests.sha256Hex(storage.getCatalog().toByteArray()))) {
            throw invalid("Training Dataset storage scope differs from its admitted source deployment");
        }
    }

    private static PangrovaException invalid(String reason) {
        return new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE, reason);
    }
}
