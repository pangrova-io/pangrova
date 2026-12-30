package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.metastore.client.ReadTaskApproval;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.lifecycle.QueryStateMachine;

import java.util.List;
import java.util.Optional;
import java.util.HashSet;

/** Only the originally selected SDK split can consume its exact foreground admission. */
record MetaPaimonReadEvidence(CoordinatorMetaCatalogAuthority catalogs, SelectedTableRead selection,
        String planSha256, List<Member> roster, Optional<SqlSessionState.Selection> session)
        implements QueryStateMachine.SelectedReadPlan {
    record Member(DataSplit split, List<Integer> ordinals) {
        Member {
            ordinals=List.copyOf(ordinals);
            if (ordinals.isEmpty() || ordinals.stream().anyMatch(i->i<0) || ordinals.size()!=org.pangrova.protocol.source.ExactSourceReadContract.memberRevisions(split).size() || split.getSplitId().isEmpty()) throw new IllegalArgumentException("Missing admitted Paimon member");
        }
    }

    private List<Integer> physicalOrdinals(){
        return roster.stream().map(m->{if(m.ordinals().size()!=1)throw new SecurityException("Not an independent Paimon file");return m.ordinals().get(0);}).toList();
    }

    MetaPaimonReadEvidence {
        roster = List.copyOf(roster);
        var all=roster.stream().flatMap(m->m.ordinals().stream()).toList();
        if (all.size()>org.pangrova.protocol.catalog.PaimonReadTaskContract.MAX_ROSTER || roster.isEmpty() || roster.size() > org.pangrova.protocol.catalog.PaimonReadTaskContract.MAX_ROSTER
                || new HashSet<>(all).size()!=all.size()
                || new HashSet<>(roster.stream().map(item -> item.split().getSplitId()).toList()).size() != roster.size()) {
            throw new IllegalArgumentException("Invalid Paimon foreground roster");
        }
    }

    ByteString approve(TaskRequest task, TaskAdmissionSealRequest seal) {
        if (!CanonicalTaskAdmissionSeals.create(task).equals(seal)
                || !Sha256Digests.matchesSha256(task.getSubstraitPlan().toByteArray(), planSha256)
                || !task.getSplitsList().equals(roster.stream().map(Member::split).toList())) {
            throw new SecurityException("Paimon read differs from its admitted plan or original split");
        }
        var access = catalogs.read(selection.tenant(), selection.principal());
        var row = catalogs.paimon().orElseThrow().current(access, selection);
        if(org.pangrova.protocol.catalog.PaimonLogicalReadTaskContract.candidate(task)){
            return ReadTaskApproval.paimonLogicalRead(row,task,roster.stream().map(Member::ordinals).toList());
        }
        return ReadTaskApproval.paimonRead(row, task, physicalOrdinals());
    }
}
