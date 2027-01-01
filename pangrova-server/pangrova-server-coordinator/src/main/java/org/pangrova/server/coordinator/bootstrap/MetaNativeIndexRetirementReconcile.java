package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.query.statement.MaintenanceLeaseGuard;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.NativeRetirementDiscovery;
import org.pangrova.persistence.coordination.api.lease.DistributedLease;
import org.pangrova.security.api.secret.SecretResolver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** One physically scoped row and one version per turn. The cursor is not a queue; Raft owns discovery and progress. */
final class MetaNativeIndexRetirementReconcile implements AutoCloseable {
    private static final Logger LOG=LoggerFactory.getLogger(MetaNativeIndexRetirementReconcile.class);
    private static final Duration CALL=Duration.ofSeconds(10),TERM=Duration.ofSeconds(30);
    private final Supplier<CoordinatorMetaRuntime> runtime;
    private final Supplier<DistributedLease> leases;
    private final CoordinatorNativeIndexRetirementDeployment deployment;
    private final MetaNativeIndexRetirement physical;
    private final java.util.concurrent.ScheduledExecutorService owner;
    private Optional<NativeRetirementDiscovery.Cursor> after=Optional.empty();
    private volatile boolean stopping;
    MetaNativeIndexRetirementReconcile(Supplier<CoordinatorMetaRuntime> runtime,Supplier<DistributedLease> leases,
            CoordinatorNativeIndexRetirementDeployment deployment,SecretResolver secrets){
        if(deployment.metaDelegate().isEmpty())throw new SecurityException("Physical reclamation requires an explicit scoped operator delegation");
        this.runtime=runtime;this.leases=leases;this.deployment=deployment;physical=new MetaNativeIndexRetirement(deployment,secrets);
        owner=Executors.newSingleThreadScheduledExecutor(r->{var t=new Thread(r,"meta-native-index-retirement");t.setDaemon(true);return t;});
        owner.scheduleWithFixedDelay(this::tick,0,1,TimeUnit.SECONDS);
    }
    private void tick(){
        if(stopping)return;
        try {
            var r=runtime.get();var deadline=MetaCallDeadline.absoluteAfter(CALL);var budget=MetaCallDeadline.start(deadline,CALL);
            r.requireConfirmedReady(budget);var holder=r.readCoordinatorEnrollment(deadline);
            var grant=deployment.authorization(r.sourceRoute(),holder,deadline);
            var page=r.tableMaintenance().nativeRetirementWork(holder,grant,after,deadline,budget);
            after=page.next();if(page.drop().isEmpty()||stopping)return;
            var candidate=page.drop().orElseThrow();var lease=leases.get();if(lease==null)return;var attempt=UUID.randomUUID();
            var key="table-maintenance:"+candidate.table();var actor=holder.getIdentity().getCoordinatorId()+":"+attempt;
            var acquired=lease.tryAcquire(key,actor,TERM);if(acquired.isEmpty())return;var term=acquired.orElseThrow();
            try(var guard=new MaintenanceLeaseGuard(lease,term,TERM)){
                var end=MetaCallDeadline.absoluteAfter(CALL);
                physical.advance(r,candidate.select(grant.tenant(),attempt,term.epoch()),()->{
                    if(stopping||Thread.currentThread().isInterrupted())throw new IllegalStateException("Retirement owner drained");
                    guard.requireHeld();
                },end,MetaCallDeadline.start(end,CALL));
            }finally{lease.release(key,actor,term.epoch());}
        }catch(Exception unavailable){if(!stopping)LOG.debug("event=exact_native_retirement_deferred",unavailable);}
    }
    @Override public void close(){
        stopping=true;owner.shutdownNow();
        try{if(!owner.awaitTermination(35,TimeUnit.SECONDS))throw new IllegalStateException("Exact retirement provider owner did not drain");}
        catch(InterruptedException x){Thread.currentThread().interrupt();throw new IllegalStateException("Could not join exact retirement provider owner",x);}
    }
}
