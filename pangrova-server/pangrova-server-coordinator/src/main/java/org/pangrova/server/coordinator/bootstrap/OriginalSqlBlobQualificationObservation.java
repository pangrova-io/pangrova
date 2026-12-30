package org.pangrova.server.coordinator.bootstrap;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.metastore.client.LanceBlobReaderClient;

/** Package-private, normally dormant. Only the independent OSS fixture installs this one-cut witness.
 * No source bytes, command bodies, Worker clients, credentials, callbacks or read grants are retained.
 */
final class OriginalSqlBlobQualificationObservation implements AutoCloseable {
    private static final AtomicReference<OriginalSqlBlobQualificationObservation> ACTIVE=new AtomicReference<>();
    private final UUID source;
    private final String fingerprint, tenant, actor;
    private final LinkedHashMap<String,MetaOriginalSqlBlobRead.ReleaseKey> proofs=new LinkedHashMap<>();
    private boolean sealed,invalid;
    private OriginalSqlBlobQualificationObservation(UUID source,String fingerprint,String tenant,String actor) {
        this.source=java.util.Objects.requireNonNull(source);
        Sha256Digests.requireSha256(fingerprint,"original OSS source");
        if(tenant.isBlank() || actor.isBlank()) throw new IllegalArgumentException("Missing original reader");
        this.fingerprint=fingerprint;this.tenant=tenant;this.actor=actor;
    }
    static OriginalSqlBlobQualificationObservation watch(UUID table,String fp,String tenant,String principal) {
        var w=new OriginalSqlBlobQualificationObservation(table,fp,tenant,principal);
        if(!ACTIVE.compareAndSet(null,w))throw new IllegalStateException("Another OSS qualification is active");
        return w;
    }
    static void acquired(LanceBlobReaderClient.Pin pin,AcceptedSourceSnapshot snapshot) {
        var w=ACTIVE.get();
        if(w!=null)w.capture(pin,snapshot);
    }
    private synchronized void capture(LanceBlobReaderClient.Pin pin,AcceptedSourceSnapshot s) {
        var q=pin.request();
        if(sealed || q.purpose()!=1 || q.snapshot()!=3 || s.version()!=3 || !q.uuid().equals(source)
                || !fingerprint.equals(s.membershipId()) || !s.tenant().equals(tenant)
                || !q.tenant().equals(tenant) || !q.actor().equals(actor))return;
        String query=q.owner().anchor().executionId();
        var original=new MetaOriginalSqlBlobRead.ReleaseKey(pin,s.tableId(),s.datasetUri(),fingerprint);
        var old=proofs.get(query);
        if(old!=null) {
            if(!old.pin().equals(pin)
                    || !old.uri().equals(s.datasetUri()) || !old.physical().equals(s.tableId()))invalid=true;
            return;
        }
        if(proofs.size()>=1024){invalid=true;return;}
        proofs.put(query,original);
    }
    synchronized List<MetaOriginalSqlBlobRead.ReleaseKey> seal() {
        sealed=true;ACTIVE.compareAndSet(this,null);
        if(invalid || proofs.size()<5)throw new IllegalStateException("Missing or inconsistent actual OSS window grants");
        return List.copyOf(proofs.values());
    }
    @Override public synchronized void close(){sealed=true;ACTIVE.compareAndSet(this,null);proofs.clear();}
}
