package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/** A single elected Worker report for every partition it was originally issued.
 * PIP1 is disjoint from the existing singleton, empty, CDC and overwrite receipts. */
public final class IcebergPartitionAppendReceipt {
    private static final int MAGIC = 0x50495031;
    private static final int MEMBER = 0x5049504d;
    private static final int MAX_BYTES = 2 * 1024 * 1024;
    private final IcebergIdentityAppendRoster roster;
    private final List<SdkWorkerWriteReceipt> files;

    private IcebergPartitionAppendReceipt(IcebergIdentityAppendRoster roster,List<SdkWorkerWriteReceipt> files) {
        this.roster = roster;
        this.files = List.copyOf(files);
        if (files.size() != roster.tuples().size()) throw invalid();
        var first = files.get(0);
        for (var f:files) if (!f.seal().equals(first.seal()) || !f.allocationSha256().equals(first.allocationSha256())
                || f.sdkFragment()[0] != '[') throw invalid();
    }

    /** Canonical tuple order. Every descriptor is the official native DataFile JSON array of one. */
    public static IcebergPartitionAppendReceipt issued(IcebergIssuedWrite allocation,
            List<CatalogObjectMembership.ExactReceipt> objects,List<byte[]> sdkFragments) {
        var roster=allocation.identityPartitions().orElseThrow();
        if (objects.size()!=roster.tuples().size() || sdkFragments.size()!=objects.size()) throw invalid();
        var members=new ArrayList<SdkWorkerWriteReceipt>(objects.size());
        for (int i=0;i<objects.size();i++) members.add(new SdkWorkerWriteReceipt(MEMBER,allocation.seal(),
                allocation.allocationSha256(),objects.get(i),sdkFragments.get(i)));
        var receipt = new IcebergPartitionAppendReceipt(roster,members);
        receipt.requireAllocation(allocation);
        return receipt;
    }

    public void requireAllocation(IcebergIssuedWrite allocated) {
        if (!allocated.identityPartitions().filter(roster::equals).isPresent()
                || !files.get(0).seal().equals(allocated.seal())
                || !Sha256Digests.equalSha256(files.get(0).allocationSha256(),allocated.allocationSha256())) throw invalid();
        var uris = allocated.uris();
        for (int i=0;i<files.size();i++) {
            var object = files.get(i).object();
            object.toMembershipReceipt(allocated.scope());
            if (!uris.get(i).equals(object.uri()) || object.revision().provider() != allocated.provider()
                    || !object.revision().matchesLocation(object.uri(),object.revision().sizeBytes())
                    || object.revision().sizeBytes()<=0) throw invalid();
        }
    }

    public IcebergIssuedWrite restoreAllocation(CatalogWriteObjectReservation.Plan plan,String outputHandleSha256) {
        var allocated = new IcebergIssuedWrite(seal(),plan.deployment(),plan.tenant(),plan.schema(),plan.table(),
                plan.tableUuid(),plan.baseSnapshot(),plan.provider(),plan.scope(),outputHandleSha256)
                .withIdentityPartitions(roster);
        requireAllocation(allocated);
        return allocated;
    }

    public TaskAdmissionSealRequest seal() { return files.get(0).seal(); }
    public IcebergIdentityAppendRoster roster() { return roster; }
    public List<CatalogObjectMembership.ExactReceipt> objects() { return files.stream().map(SdkWorkerWriteReceipt::object).toList(); }
    public List<byte[]> fragments() { return files.stream().map(SdkWorkerWriteReceipt::sdkFragment).toList(); }

    public byte[] encode() {
        try (var bytes=new ByteArrayOutputStream(); var out=new DataOutputStream(bytes)) {
            out.writeInt(MAGIC);
            byte[] head=roster.encode();
            out.writeInt(head.length);out.write(head);
            for (var f:files) {
                byte[] member=f.encode();
                if (member.length>MAX_BYTES-bytes.size()-Integer.BYTES) throw invalid();
                out.writeInt(member.length);out.write(member);
            }
            return bytes.toByteArray();
        } catch (IOException impossible) {throw new IllegalStateException(impossible);}
    }

    public static boolean isEnvelope(byte[] encoded) {return SdkWorkerWriteReceipt.isEnvelope(MAGIC,encoded);}

    public static IcebergPartitionAppendReceipt decode(byte[] bytes) {
        if (!isEnvelope(bytes) || bytes.length>MAX_BYTES) throw invalid();
        try(var in=new DataInputStream(new ByteArrayInputStream(bytes))) {
            in.readInt();
            var roster=IcebergIdentityAppendRoster.decode(field(in,16+17*IcebergIdentityAppendRoster.MAX_FILES));
            var members=new ArrayList<SdkWorkerWriteReceipt>(roster.tuples().size());
            for (int i=0;i<roster.tuples().size();i++) members.add(SdkWorkerWriteReceipt.decode(MEMBER,field(in,MAX_BYTES)));
            var decoded=new IcebergPartitionAppendReceipt(roster,members);
            if(in.read()!=-1 || !Arrays.equals(decoded.encode(),bytes)) throw invalid();
            return decoded;
        }catch(IOException malformed){throw new IllegalArgumentException("Truncated Iceberg partition cohort",malformed);}
    }

    private static byte[] field(DataInputStream in,int maximum)throws IOException {
        int size=in.readInt();
        if(size<1 || size>maximum || size>in.available())throw invalid();
        return in.readNBytes(size);
    }
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("Changed exact original Iceberg partition cohort");}
}
