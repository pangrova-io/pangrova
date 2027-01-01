package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.query.lifecycle.QueryStateMachine;

import java.util.List;

/** The final original two-role stage, not two independent general SELECT approvals. */
record MetaIntervalMaterializationEvidence(SelectedTableRead selection,SelectedTableRead base,
        MetaMaterializationIntervalRead.Admitted interval,String planSha256,List<DataSplit> baseSplits,List<DataSplit> targetSplits)
        implements QueryStateMachine.SelectedReadPlan {
    MetaIntervalMaterializationEvidence {
        Sha256Digests.requireSha256(planSha256,"original materialization interval execution");
        baseSplits=List.copyOf(baseSplits);targetSplits=List.copyOf(targetSplits);
        if(!(base.queryPin().orElse(null) instanceof MetaMaterializationIntervalPlanning.BaseContext original)
                ||original.interval()!=interval||selection.queryPin().isPresent()||baseSplits.isEmpty()||targetSplits.isEmpty()
                ||Math.addExact(baseSplits.size(),targetSplits.size())>512||!base.tenant().equals(selection.tenant())
                ||!base.principal().equals(selection.principal())||!base.deployment().equals(selection.deployment())
                ||base.authorizationRevision()!=selection.authorizationRevision()
                ||baseSplits.stream().anyMatch(split->!split.getSourceId().equals(base.name().toString()))
                ||targetSplits.stream().anyMatch(split->!split.getSourceId().equals(selection.name().toString())))
            throw new SecurityException("Foreign original interval stage");
        var ids=new java.util.HashSet<String>();
        if(java.util.stream.Stream.concat(baseSplits.stream(),targetSplits.stream()).anyMatch(split->!ids.add(split.getSplitId())))
            throw new SecurityException("Duplicate original interval physical member");
    }
    List<DataSplit> splits(){return java.util.stream.Stream.concat(baseSplits.stream(),targetSplits.stream()).toList();}
}
