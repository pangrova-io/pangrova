package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.lifecycle.QueryStateMachine;
import java.util.List;
import java.util.Optional;

/** The entire original SDK member roster and final private output task plan, never a partial candidate. */
record MetaNativeMaterializationInputEvidence(SelectedTableRead selection,IcebergInputReader.Target target,
        IcebergInputReader.Input input,String planSha256,List<DataSplit> splits,Optional<SqlSessionState.Selection> session)
        implements QueryStateMachine.SelectedReadPlan {
    MetaNativeMaterializationInputEvidence {
        Sha256Digests.requireSha256(planSha256,"original Native private write");
        splits=List.copyOf(splits);
        if(splits.isEmpty()||java.util.Set.copyOf(splits).size()!=splits.size()||input.nativeEvidence().isEmpty()
                ||!selection.name().catalog().equals(target.catalog())||!selection.name().schema().equals(target.schema())
                ||!selection.name().table().equals(target.table()))throw new SecurityException("Changed original native input");
        MetaTableReadAuthorization.Policy.require(selection,input);
    }
}
