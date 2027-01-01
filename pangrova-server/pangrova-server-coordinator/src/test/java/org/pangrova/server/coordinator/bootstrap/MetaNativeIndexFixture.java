package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.metastore.client.NativeIndexAcceptance;

import java.util.*;

/**
 * Test reads use the process's original Meta credentials and replay the production Native contract.
 */
public final class MetaNativeIndexFixture {
    private MetaNativeIndexFixture() {}

    public record Evidence(
            IndexDescriptor descriptor,
            Optional<GenerationManifest> manifest,
            List<GenerationOutput> outputs,
            Map<String, GenerationSplit> splits) {}

    public static NativeIndexAcceptance.Cut local(
            MetaFileFixture host, ConnectorSession session, String fqn, String index) {
        var parts = fqn.split("\\.", -1);
        if (parts.length != 3)
            throw new IllegalArgumentException("A three-part Native source is required");
        var r = host.runtime();
        return NativeIndexAcceptance.observe(
                r.sourceCatalogAuthority(),
                r.indexAuthority(),
                r.generationJobs(),
                session.getProperties().get("tenant_id"),
                session.getUser(),
                parts[0],
                parts[1],
                parts[2],
                index,
                Optional.empty());
    }

    public static Evidence verify(NativeIndexAcceptance.Cut cut) {
        var h = cut.header();
        var row = h.row();
        var s = h.scope();
        var def = row.definition();
        var proof =
                h.publication()
                        .map(
                                p -> {
                                    if (!p.tableId().equals(h.table()) || !p.row().equals(row))
                                        throw new IllegalStateException(
                                                "Different Native index declaration");
                                    return MetaNativeIndexEvidence.replay(
                                            s,
                                            p,
                                            cut.original().orElseThrow(),
                                            rank -> Optional.of(cut.ranks().get(rank)));
                                });
        String snapshot = Long.toString(def.snapshot().snapshotId());
        var desc =
                new IndexDescriptor(
                        row.id().toString(),
                        def.name(),
                        s.catalog(),
                        s.schema(),
                        s.table(),
                        def.columns(),
                        IndexType.fromStableId(def.type()),
                        def.properties(),
                        proof.isPresent() ? IndexState.READY : IndexState.BUILDING,
                        null,
                        row.generation(),
                        snapshot,
                        proof.isPresent() ? snapshot : null,
                        row.created(),
                        row.updated(),
                        s.tenant());
        return new Evidence(
                desc,
                proof.map(MetaNativeIndexEvidence.Verified::manifest),
                proof.map(MetaNativeIndexEvidence.Verified::outputs).orElse(List.of()),
                proof.map(MetaNativeIndexEvidence.Verified::splits).orElse(Map.of()));
    }
}
