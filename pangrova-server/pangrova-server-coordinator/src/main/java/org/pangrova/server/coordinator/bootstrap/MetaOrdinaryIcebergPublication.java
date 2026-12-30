package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergAppendWinner;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.IcebergIssuedWrite;
import org.pangrova.protocol.catalog.IcebergOriginalSdkWriteFormat;
import org.pangrova.protocol.catalog.IcebergOriginalWriteIntent;
import org.pangrova.protocol.catalog.IcebergOriginalWriteParent;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/** Stages and independently reopens one real first APPEND. Only the original Meta journal may commit its result. */
final class MetaOrdinaryIcebergPublication {
    private static final int PAGE_SIZE = 64;

    private MetaOrdinaryIcebergPublication() {}

    /** Empty means every elected original was an explicit zero-row receipt; it never acquires a snapshot. */
    static Optional<IcebergCatalogPublication.Retained> prepareFirst(
            IcebergOriginalSdkWriteFormat format, SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Authority authority, IcebergOriginalWriteParent parent,
            IcebergOriginalWriteIntent intent, Map<String, String> resolvedCatalog, Path drafts, long spoolLimit,
            Runnable checkOwner) throws IOException {
        return prepare(format,declaration,authority,parent,intent,resolvedCatalog,drafts,spoolLimit,checkOwner,Map.of());
    }

    static Optional<IcebergCatalogPublication.Retained> prepare(
            IcebergOriginalSdkWriteFormat format, SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Authority authority, IcebergOriginalWriteParent parent,
            IcebergOriginalWriteIntent intent, Map<String, String> resolvedCatalog, Path drafts, long spoolLimit,
            Runnable checkOwner,Map<String,Receipt> previous) throws IOException {
        return prepare(format,declaration,authority,parent,intent,resolvedCatalog,drafts,spoolLimit,checkOwner,previous,()->{});
    }

    @FunctionalInterface
    interface OriginalRedo { void require() throws IOException; }

    static Optional<IcebergCatalogPublication.Retained> prepare(
            IcebergOriginalSdkWriteFormat format, SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Authority authority, IcebergOriginalWriteParent parent,
            IcebergOriginalWriteIntent intent, Map<String, String> resolvedCatalog, Path drafts, long spoolLimit,
            Runnable checkOwner,Map<String,Receipt> previous,OriginalRedo beforeMetadata) throws IOException {
        checkOwner.run();
        var plan = authority.plan();
        if (plan.baseSnapshot()!=parent.identity().snapshot() || parent.initial()!=previous.isEmpty()
                || parent.initial() && parent.identity().sequence()!=0
                || !parent.initial() && (parent.identity().sequence()<1 || parent.identity().sequence()==Long.MAX_VALUE
                        || !parent.metadata().toMembershipReceipt(plan.scope()).equals(previous.get(parent.metadata().uri())))
                || !plan.tableUuid().equals(parent.identity().tableUuid())
                || !plan.scope().tableRoot().equals(parent.identity().tableRoot())
                || !plan.deployment().equals(declaration.deployment()) || intent.copyFile() != null
                || intent.cdcSource() != null || !"INSERT".equals(intent.writeMode())
                || intent.authorizationReceipt().declaration().hasGeneratedColumns()
                || parent.metadata().revision().provider() != plan.provider()) {
            throw new SecurityException("First APPEND differs from its original empty Iceberg table");
        }
        String base = parent.metadata().uri();
        format.verifyPlan(intent, declaration, plan, base);
        if (intent.winners().size() > IcebergCatalogPublication.MAX_MEMBERS
                || intent.winners().stream().mapToLong(com.google.protobuf.ByteString::size).sum() > 64L * 1024 * 1024) {
            throw new IllegalArgumentException("Excessive original Iceberg winners");
        }
        var elected = IcebergAppendWinner.receipts(plan,
                IcebergIssuedWrite.originalOutputHandleSha256(intent.writeOutputBinding()), intent.fragments());
        if (spoolLimit <= 0 || elected.values().stream().anyMatch(row -> row.bytes() > spoolLimit)) {
            throw new SecurityException("An elected Iceberg Worker file exceeds its admitted per-task spool bound");
        }
        // The Worker report proves election. It cannot stand in for the independent original Parquet readback.
        format.verifyElectedAppendObjects(intent, declaration, plan, elected, resolvedCatalog, checkOwner);
        var source = new HashMap<String,Receipt>(previous);
        if (parent.initial()) source.put(base,parent.metadata().toMembershipReceipt(plan.scope()));
        if ((long)elected.size()+source.size()>IcebergCatalogPublication.MAX_MEMBERS) throw new SecurityException("Original append cohort exceeds contract");
        for(var member:elected.entrySet()){
            if(source.putIfAbsent(member.getKey(),member.getValue())!=null) throw new SecurityException("Worker APPEND replaced a pre-existing immutable member");
        }
        if(!elected.isEmpty()) beforeMetadata.require();
        var before = originals(format, declaration, resolvedCatalog, authority, checkOwner, source);
        if (elected.isEmpty()) {
            if (!before.equals(source)) throw new SecurityException("Empty APPEND already has SDK metadata slots");
            format.verifyEmptyAppend(intent, declaration, plan);
            checkOwner.run();
            return Optional.empty();
        }
        checkOwner.run();
        var recovered = completedOriginal(base, source, before);
        var request = recovered != null ? recovered
                : format.prepare(intent, declaration, authority, base, before, resolvedCatalog, drafts, spoolLimit);
        if (!base.equals(request.baseMetadataUri())) throw new SecurityException("First APPEND changed its base");
        var closed = originals(format, declaration, resolvedCatalog, authority, checkOwner, source);
        checkOwner.run();
        var proof = format.verifyPublication(intent, declaration, plan, request, closed, resolvedCatalog);
        var members = new HashMap<String, Receipt>();
        var ordered = new java.util.ArrayList<Receipt>(proof.selected().size());
        for (var required : proof.selected()) {
            var exact = closed.get(required.uri());
            if (exact == null || members.putIfAbsent(required.uri(), exact) != null) {
                throw new SecurityException("SDK closure is missing a unique original receipt");
            }
            ordered.add(exact);
        }
        var seal = CatalogObjectMembership.verify(plan.scope(), proof.selected().iterator(), ordered.iterator());
        if (proof.sequence() != Math.addExact(parent.identity().sequence(),1) || proof.snapshotId()==parent.identity().snapshot() || !members.containsKey(request.metadataUri()) || members.containsKey(base)
                || !members.keySet().containsAll(elected.keySet())
                || !Sha256Digests.equalSha256(seal.digest(plan.scope()), proof.membershipDigest())) {
            throw new SecurityException("SDK first snapshot differs from original committed membership");
        }
        checkOwner.run();
        return Optional.of(new IcebergCatalogPublication.Retained(plan, request.metadataUri(), proof.snapshotId(),
                proof.sequence(), proof.membershipDigest(), members));
    }

    /** Private refresh has a distinct original writer and real zero-file output snapshot semantics.
     * It shares only the official SDK object-closure algorithm and the qualified slot custodian. */
    static IcebergCatalogPublication.Retained preparePrivateMaterialization(
            IcebergOriginalSdkWriteFormat format,SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Authority authority,IcebergOriginalWriteParent parent,
            IcebergOriginalWriteIntent intent,Map<String,String> resolvedCatalog,Path drafts,long spoolLimit,
            Runnable checkOwner) throws IOException {
        checkOwner.run();var plan=authority.plan();
        if(!parent.initial()||parent.identity().sequence()!=0||plan.baseSnapshot()!=-1
                ||!plan.tableUuid().equals(parent.identity().tableUuid())
                ||!plan.scope().tableRoot().equals(parent.identity().tableRoot())
                ||!plan.deployment().equals(declaration.deployment())||parent.metadata().revision().provider()!=plan.provider()
                ||intent.winners().size()!=1||spoolLimit<=0){
            throw new SecurityException("Private generation differs from its original exact empty CREATE");
        }
        var base=parent.metadata().uri();
        format.verifyPrivateMaterializationPlan(intent,declaration,plan,base);
        var elected=IcebergAppendWinner.receipts(plan,
                IcebergIssuedWrite.originalOutputHandleSha256(intent.writeOutputBinding()),intent.fragments());
        if(elected.values().stream().anyMatch(row->row.bytes()>spoolLimit)){
            throw new SecurityException("Private elected original exceeds spool bound");
        }
        format.verifyPrivateMaterializationWinners(intent,declaration,plan,elected,resolvedCatalog,checkOwner);
        var original=new HashMap<String,Receipt>();
        original.put(base,parent.metadata().toMembershipReceipt(plan.scope()));
        for(var winner:elected.entrySet()){
            if(original.putIfAbsent(winner.getKey(),winner.getValue())!=null)throw new SecurityException("Private SDK winner replaced an original");
        }
        var before=originals(format,declaration,resolvedCatalog,authority,checkOwner,original,true);
        var recovered=completedOriginal(base,original,before);
        var request=recovered!=null?recovered
                :format.preparePrivateMaterialization(intent,declaration,authority,base,before,resolvedCatalog,drafts,spoolLimit);
        if(!base.equals(request.baseMetadataUri()))throw new SecurityException("Private SDK candidate changed original empty declaration");
        var closed=originals(format,declaration,resolvedCatalog,authority,checkOwner,original,true);
        checkOwner.run();
        var proof=format.verifyPrivateMaterialization(intent,declaration,plan,request,closed,resolvedCatalog);
        var members=new HashMap<String,Receipt>();
        var ordered=new java.util.ArrayList<Receipt>(proof.selected().size());
        for(var required:proof.selected()){
            var exact=closed.get(required.uri());
            if(exact==null||members.putIfAbsent(required.uri(),exact)!=null)
                throw new SecurityException("Private SDK closure lacks one exact member");
            ordered.add(exact);
        }
        var seal=CatalogObjectMembership.verify(plan.scope(),proof.selected().iterator(),ordered.iterator());
        if(proof.sequence()!=1||proof.snapshotId()<=0||!members.containsKey(request.metadataUri())||members.containsKey(base)
                ||!members.keySet().containsAll(elected.keySet())||!Sha256Digests.equalSha256(seal.digest(plan.scope()),proof.membershipDigest())){
            throw new SecurityException("Private SDK first actual snapshot or elected closure changed");
        }
        checkOwner.run();
        return new IcebergCatalogPublication.Retained(plan,request.metadataUri(),proof.snapshotId(),proof.sequence(),proof.membershipDigest(),members);
    }

    /** Pure read of the original write roster. Inherited metadata or Worker output is not an SDK submission. */
    static IcebergCatalogPublication.Request completedOriginal(String base, Map<String, Receipt> input,
            Map<String, Receipt> roster) {
        if (!roster.entrySet().containsAll(input.entrySet())) {
            throw new SecurityException("Recovered inventory changed the original source");
        }
        if (input.size() == roster.size()) return null;
        String finalMetadata = null;
        for (String uri : roster.keySet()) {
            if (input.containsKey(uri) || !(uri.endsWith(".metadata.json") || uri.endsWith(".metadata.json.gz"))) continue;
            if (finalMetadata != null) throw new SecurityException("Original SDK invocation has multiple final metadata files");
            finalMetadata = uri;
        }
        if (finalMetadata == null) {
            throw new IllegalStateException("Original SDK metadata is incomplete; do not issue a second append");
        }
        return new IcebergCatalogPublication.Request(base, finalMetadata);
    }

    /** Only the original SDK metadata slot page, not a bucket listing or the current object version. */
    private static Map<String, Receipt> originals(IcebergOriginalSdkWriteFormat format,
            SourceCatalogDeclaration declaration, Map<String, String> resolvedCatalog,
            CatalogWriteObjectReservation.Authority authority, Runnable checkOwner, Map<String, Receipt> source)
            throws IOException {
        return originals(format,declaration,resolvedCatalog,authority,checkOwner,source,false);
    }

    private static Map<String, Receipt> originals(IcebergOriginalSdkWriteFormat format,
            SourceCatalogDeclaration declaration, Map<String, String> resolvedCatalog,
            CatalogWriteObjectReservation.Authority authority, Runnable checkOwner, Map<String, Receipt> source,
            boolean authenticatedOriginalOrder) throws IOException {
        var members = new HashMap<>(source);
        var plan = authority.plan();
        // NativeSlotWindow validates its own primary authenticated path order,
        // with opaque UUID cursors. It is not a UUID-sorted SQL inventory.
        var seenNativeSlots=new java.util.HashSet<UUID>();
        UUID after = null;
        while (true) {
            checkOwner.run();
            var page = authority.recoverPage(after, PAGE_SIZE);
            if (page.isEmpty()) return Map.copyOf(members);
            if (page.size() > PAGE_SIZE || (long) members.size() + page.size() > IcebergCatalogPublication.MAX_MEMBERS) {
                throw new SecurityException("Excessive original Iceberg slot page");
            }
            for (var row : page) {
                var slot = row.slot();
                if (!plan.equals(slot.plan()) || (authenticatedOriginalOrder
                        ?!seenNativeSlots.add(slot.id())||slot.id().equals(after)
                        :after!=null&&after.toString().compareTo(slot.id().toString())>=0)
                        || !slot.uri().startsWith(plan.scope().tableRoot() + "/metadata/")) {
                    throw new SecurityException("Foreign or unordered Iceberg metadata slot");
                }
                if (row.state() == CatalogWriteObjectState.ACKNOWLEDGED) {
                    checkOwner.run();
                    format.recoverAcknowledged(declaration, resolvedCatalog, authority, slot);
                } else if (row.state() != CatalogWriteObjectState.VERIFIED) {
                    throw new IllegalStateException("Original Iceberg submission is unresolved; it cannot be repeated");
                }
                // recoverAcknowledged confirms the same version using an independent original full-body read.
                var exact = slot.verified(row.original().orElseThrow(), slot.sha256());
                if (members.putIfAbsent(slot.uri(), exact) != null) {
                    throw new SecurityException("Repeated original Iceberg metadata or colliding Worker data");
                }
                after = slot.id();
            }
        }
    }
}
