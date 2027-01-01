package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotPlanningReceipt;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotQualificationReceipt;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceHoldStatus;
import org.pangrova.metastore.client.TrainingDatasetClient;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.time.Instant;
import java.util.List;
import java.util.function.Function;

import static org.pangrova.server.coordinator.bootstrap.MetaDatasetLifecycle.require;

/** Immutable private metadata evidence. A parent revision CAS excludes concurrent retirement;
 * replays inspect actual source coverage again. Never publishes, prepares a data lease or activates a read. */
final class MetaPaimonDatasetQualification {
    private MetaPaimonDatasetQualification() {}

    private record Cut(MetaDatasetLifecycle.Edit edit, SnapshotPlanningReceipt plan) {
        void unchanged() {
            var before=edit.before();
            require(before.equals(edit.call().require(edit.key())));
            edit.call().workflow().requireLive();
        }
    }

    private static Cut cut(MetaDatasetLifecycle owner,Key key,Intent intent,Instant now) {
        var call=owner.operation();
        var edit=MetaDatasetLifecycle.Edit.of(call,call.require(key));
        edit.live(intent,now);
        var d=edit.definition(); var holds=edit.document().holds(); var row=edit.before().row();
        require(d.privateSingletonQualification() && holds.size()==1 && row.holds().size()==1
                && row.holds().get(0).paimon().isPresent() && row.holds().get(0).phase()==TrainingDatasetClient.Phase.PINNED
                && row.holds().get(0).paimon().orElseThrow().owner().equals(holds.get(0).owner())
                && edit.ledger().phase==DatasetLedger.Phase.ACQUIRING && edit.ledger().snapshot==null && edit.ledger().published==null);
        var manifest=TrainingDatasetLifecycleStore.snapshotCandidateManifestSha256(d,edit.document().logical(),
                intent,DeferredAuthorizationScopeCodec.sha256(intent.authorizationScope()),holds);
        return new Cut(edit,new SnapshotPlanningReceipt(edit.current(),edit.document().logical(),
                List.of(new SourceHoldStatus(holds.get(0),TrainingDatasetPinState.PINNED)),manifest));
    }

    static <T> T inspect(MetaDatasetLifecycle owner,Key key,Intent intent,Instant now,Function<SnapshotPlanningReceipt,T> inspect) {
        var cut=cut(owner,key,intent,now);
        var result=inspect.apply(cut.plan());
        cut.unchanged();
        return result;
    }

    static SnapshotQualificationReceipt record(MetaDatasetLifecycle owner,Key key,Intent intent,Instant now,
            Function<SnapshotPlanningReceipt,String> inspect) {
        var cut=cut(owner,key,intent,now);
        var coverage=inspect.apply(cut.plan());
        var edit=cut.edit();var existing=edit.ledger().privatePaimonQualification;
        if(existing!=null){
            require(existing.memberCount()==1 && existing.manifestSha256().equals(cut.plan().manifestSha256())
                    && existing.coverageSha256().equals(coverage));
            cut.unchanged();
            return existing;
        }
        var observed=new SnapshotQualificationReceipt(cut.plan().manifestSha256(),coverage,1,now);
        edit.ledger().privatePaimonQualification=observed;
        edit.commit(); // immutable expected parent, before returning even the first receipt
        var after=MetaDatasetLifecycle.Edit.of(edit.call(),edit.call().require(key));
        after.live(intent,now);
        require(observed.equals(after.ledger().privatePaimonQualification) && after.before().row().document().equals(edit.before().row().document()));
        return observed;
    }
}
