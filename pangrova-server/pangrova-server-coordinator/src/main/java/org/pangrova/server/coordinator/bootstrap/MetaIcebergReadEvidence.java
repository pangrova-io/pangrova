package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.lifecycle.QueryStateMachine;

import java.util.Optional;

/** Exact protected plan retained on the issuing query owner. No lookup by query ID alone. */
record MetaIcebergReadEvidence(SelectedTableRead selection, IcebergInputReader.Target target,
        IcebergInputReader.Input input, String planSha256, DataSplit split,
        Optional<SqlSessionState.Selection> session, Optional<MetaQualityRead> quality, Optional<MetaScalarSelection> index)
        implements QueryStateMachine.SelectedReadPlan {
    MetaIcebergReadEvidence(SelectedTableRead selection, IcebergInputReader.Target target, IcebergInputReader.Input input,
            String planSha256, DataSplit split, Optional<SqlSessionState.Selection> session, Optional<MetaQualityRead> quality) {
        this(selection,target,input,planSha256,split,session,quality,Optional.empty());
    }

    MetaIcebergReadEvidence {
        Sha256Digests.requireSha256(planSha256, "plan");
        if (split == null || index.isPresent() && (quality.isPresent() || !index.orElseThrow().split().equals(split))
                || index.isPresent() != (split.getFileDetail().getIndexEvalHintsCount()>0)
                || session.isPresent() && quality.isPresent()
                || !selection.tenant().equals(target.tenant()) || !selection.principal().equals(target.principal())
                || selection.authorizationRevision() != target.authorizationRevision()
                || !selection.name().catalog().equals(target.catalog())
                || !selection.deployment().incarnation().equals(target.incarnation())
                || selection.deployment().revision() != target.catalogRevision()
                || !selection.name().schema().equals(target.schema())
                || !selection.name().table().equals(target.table())
                || input.rowFilter().isPresent()
                || input.columns().stream().anyMatch(c -> c.requiresMask())) {
            throw new SecurityException("Different selected Iceberg read");
        }
        MetaTableReadAuthorization.Policy.require(selection, input);
    }

    static MetaIcebergReadEvidence require(QueryStateMachine state) {
        if (!(state.requireSelectedReadPlan() instanceof MetaIcebergReadEvidence evidence)) {
            throw new SecurityException("Missing selected Iceberg task evidence");
        }
        return evidence;
    }
}
