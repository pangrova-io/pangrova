package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.EncodedIntent;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.frame;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Exact original managed format intent. Encoding is not SDK I/O authority. */
@Internal
public final class ManagedFormatIntentCodec {
    private static final int QUALIFY_NATIVE_POLICY = 3;
    private static final int ABORT_NEVER_DISPATCHED = 3;
    private static final int PROVIDER_ADMIT = 6;
    private static final int ACKNOWLEDGE = 7;
    private static final int GLOBAL_NAME_PAGE = 3;
    private static final int MAX_NAMESPACE_BYTES = 128;
    private static final int MAX_OBJECT_TEXT = 1024;
    private static final int MAX_TEXT = 4096;
    private static final int MAX_NATIVE_POLICY = 8192;
    private static final int MAX_NATIVE_ORIGIN = 64 * 1024;
    private static final byte[] POLICY_PREFIX = ascii("PANGROVA-META-ORIGINAL-SIGNED-NATIVE-PROOF-POLICY-V17\0");
    private static final byte[] ORIGIN_PREFIX = ascii("PANGROVA-META-ORIGINAL-SIGNED-NATIVE-NAMESPACE-V17\0");
    private static final int NAME_PROOF_BYTES = 32 + 2 * 256 * 32;

    private ManagedFormatIntentCodec() {}

    public enum Format {
        ICEBERG(1), PAIMON(2);
        private final int tag;

        Format(int tag) { this.tag = tag; }
        int tag() { return tag; }
    }

    public record Identity(String tenant, String catalog, String schema, String table,
            String deploymentIncarnation, long deploymentRevision, UUID tableUuid,
            String tableRoot, String storageNamespaceSha256, ByteString nativeCatalogNamespaceId) {
        public Identity {
            if (deploymentRevision <= 0 || Objects.requireNonNull(tableUuid).equals(new UUID(0, 0))
                    || nativeCatalogNamespaceId.isEmpty() || nativeCatalogNamespaceId.size() > MAX_NAMESPACE_BYTES) {
                throw invalid();
            }
            nativeCatalogNamespaceId = MetaWireCodec.snapshot(nativeCatalogNamespaceId);
            digestBytes(storageNamespaceSha256);
            for (String part : List.of(tenant, catalog, schema, table)) {
                if (part.equals("*")) {
                    throw invalid();
                }
            }
        }

        @Override public ByteString nativeCatalogNamespaceId() {
            return MetaWireCodec.snapshot(nativeCatalogNamespaceId);
        }
    }

    public record Namespace(String rootUri, String providerScopeSha256, String exclusiveNamespaceSha256,
            String signedPolicySha256, ObjectRef originalSignedPolicy) {
        public Namespace {
            digestBytes(providerScopeSha256);
            digestBytes(exclusiveNamespaceSha256);
            digestBytes(signedPolicySha256);
            originalSignedPolicy.requireLimit(MAX_NATIVE_POLICY);
            if (!Sha256Digests.equalSha256(originalSignedPolicy.revision().scopeSha256(), providerScopeSha256)) {
                throw invalid();
            }
        }
    }

    public record Write(Format format, Identity identity, Namespace proofNamespace, DdlOwner owner,
            String principal, String fingerprint, String subjectAttestationSha256, String queryAdmissionSha256,
            String authorizationReceiptSha256, String declarationSha256, String electedFragmentsSha256,
            String writeOutputBindingSha256, String baseHeadSha256, long baseHeadRevision) {
        public Write {
            Objects.requireNonNull(format);
            Objects.requireNonNull(identity);
            Objects.requireNonNull(proofNamespace);
            Objects.requireNonNull(owner);
            if (owner.anchor().fencingToken() <= 0 || baseHeadRevision <= 0) {
                throw invalid();
            }
            for (String digest : List.of(fingerprint, subjectAttestationSha256, queryAdmissionSha256,
                    authorizationReceiptSha256, declarationSha256, electedFragmentsSha256,
                    writeOutputBindingSha256, baseHeadSha256)) {
                digestBytes(digest);
            }
        }
    }

    public sealed interface Action permits Admit, AdmitOrdinary, AdmitMaterialization, Publish, AbortNeverDispatched, SlotEffect, NativeControl, BoundEffect {
        int tag();
    }

    /** Only the currently signed original actor can use these private native steps. */
    public sealed interface Step permits SdkPreparationVote,ReserveArchive,ReserveNamePage, StartSlot, VerifySlot, ConfirmNamePage, ReserveSdkTarget, CheckpointBoundary, CheckpointPage {}
    /** The original four absence paths: physical scope/key and URI, then write serial and SDK key.
     * A zero-length path is permitted only for the corresponding genuinely empty root. */
    /** Reproducible selection from the original SDK metadata, exact versioned PIM1 and original elected input. */
    public record SdkCandidate(long snapshot,long sequence,long members,String membership,String metadata,String closure){
        public SdkCandidate{
            if(snapshot<=0||sequence<=0||members<1||members>100000)throw invalid();
            for(var h:List.of(membership,metadata,closure))digestBytes(h);
        }
        void append(DataOutputStream out)throws IOException{
            out.writeLong(snapshot);out.writeLong(sequence);out.writeLong(members);
            for(var h:List.of(membership,metadata,closure))out.write(digestBytes(h));
        }
    }
    public record SdkPreparationVote(boolean independent,String original,SdkCandidate result) implements Step{
        public SdkPreparationVote{digestBytes(original);Objects.requireNonNull(result);}
    }
    public record ReserveArchive(String checkpoint,TransferTarget target) implements Step{
        public ReserveArchive{digestBytes(checkpoint);Objects.requireNonNull(target);target.requireLimit(64L*1024*1024*1024);}
    }
    public record ReserveSdkTarget(UUID reservation,TransferTarget target,List<ByteString> paths) implements Step {
        public ReserveSdkTarget {
            Objects.requireNonNull(target);Objects.requireNonNull(reservation);
            if((reservation.getMostSignificantBits() & ~3L)!=0x50414e47534c8000L
                    ||(reservation.getLeastSignificantBits() & 0xc000000000000000L)!=0x8000000000000000L
                    ||((reservation.getMostSignificantBits()&3L)==0 && (reservation.getLeastSignificantBits() & 0x3fffffffffffffffL)==0))throw invalid();
            paths=List.copyOf(paths);if(paths.size()!=4||paths.stream().mapToLong(ByteString::size).sum()>24576)throw invalid();
            paths=paths.stream().map(MetaWireCodec::snapshot).toList();
        }
        void append(DataOutputStream out)throws IOException{
            uuid(out,reservation);out.write(target.canonicalBytes(Long.MAX_VALUE));for(var p:paths){out.writeShort(p.size());p.writeTo(out);}
        }
    }
    public record CheckpointBoundary(UUID reservation,boolean complete) implements Step{public CheckpointBoundary{Objects.requireNonNull(reservation);}}
    public record CheckpointPage(ByteString path,boolean confirm) implements Step{public CheckpointPage{path=boundedPath(path);}}
    public record ReserveNamePage(ByteString path) implements Step { public ReserveNamePage { path=boundedPath(path); } }
    public record ConfirmNamePage(ByteString path) implements Step { public ConfirmNamePage { path=boundedPath(path); } }
    private static ByteString boundedPath(ByteString path){if(path==null||path.size()>32768)throw invalid();return MetaWireCodec.snapshot(path);}
    public record StartSlot(Address address,String expectedSlot,Instant deadline) implements Step{
        public StartSlot{Objects.requireNonNull(address);digestBytes(expectedSlot);Objects.requireNonNull(deadline);if(deadline.getNano()%1000!=0)throw invalid();}
    }
    public record VerifySlot(Address address,String expectedSlot,TransferObject original,String readSha256) implements Step {
        public VerifySlot{Objects.requireNonNull(address);digestBytes(expectedSlot);Objects.requireNonNull(original);if(!original.contentSha256().equals(readSha256))throw invalid();}
    }
    public record NativeControl(String expectedJournal,String expectedCustody, Actor actor,Step step) implements Action {
        public NativeControl{digestBytes(expectedJournal);digestBytes(expectedCustody);Objects.requireNonNull(actor);Objects.requireNonNull(step);}
        public int tag(){return 5;}
        byte[] body(){return encode(out->{
            out.write(digestBytes(expectedJournal));out.write(digestBytes(expectedCustody));out.write(digestBytes(actor.certificateSha256()));
            out.write(digestBytes(actor.permanentProcessSha256()));out.writeLong(actor.enrollmentRevision());
            if(step instanceof CheckpointBoundary c){out.writeByte(c.complete()?9:6);uuid(out,c.reservation());}
            else if(step instanceof CheckpointPage page){out.writeByte(page.confirm()?8:7);out.writeShort(page.path().size());page.path().writeTo(out);}
            else if(step instanceof SdkPreparationVote a){out.writeByte(a.independent()?12:11);out.write(digestBytes(a.original()));a.result().append(out);}
            else if(step instanceof ReserveArchive a){out.writeByte(10);out.write(digestBytes(a.checkpoint()));out.write(a.target().canonicalBytes(64L*1024*1024*1024));}
            else if(step instanceof ReserveSdkTarget original){out.writeByte(5);original.append(out);}
            else if(step instanceof ReserveNamePage pg){out.writeByte(1);out.writeShort(pg.path().size());pg.path().writeTo(out);}
            else if(step instanceof ConfirmNamePage pg){out.writeByte(4);out.writeShort(pg.path().size());pg.path().writeTo(out);}
            else if(step instanceof StartSlot start){out.writeByte(2);writeAddress(out,start.address());out.write(digestBytes(start.expectedSlot()));
                out.writeLong(start.deadline().getEpochSecond());out.writeInt(start.deadline().getNano());}
            else if(step instanceof VerifySlot verify){out.writeByte(3);writeAddress(out,verify.address());out.write(digestBytes(verify.expectedSlot()));
                verify.original().encodeTo(out);out.write(digestBytes(verify.readSha256()));}
        });}
    }
    /** Generic effect records remain non-authoritative. This form additionally names
     * the one accepted SQL REDO or private materialization admission in the current journal. */
    public record BoundEffect(String originalAdmission, SlotEffect slot) implements Action {
        public BoundEffect{digestBytes(originalAdmission);Objects.requireNonNull(slot);}
        public int tag(){return slot.tag();}
    }
    public static ByteString nativeOperation(Write w,Action action){
        byte[] commitment=SourceCatalogIntentCodec.hash(ascii("PANGROVA-META-ORIGINAL-NATIVE-WRITE-V17\0"),encode(out->write(out,w)));
        if(action instanceof NativeControl c)return ByteString.copyFrom(SourceCatalogIntentCodec.hash(ascii("PANGROVA-META-NATIVE-SLOT-CONTROL-V17\0"),
                encode(out->{out.write(commitment);out.write(c.body());})));
        if(action instanceof BoundEffect b)return ByteString.copyFrom(SourceCatalogIntentCodec.hash(ascii("PANGROVA-META-NATIVE-SLOT-EFFECT-V17\0"),
                encode(out->{out.write(commitment);out.write(digestBytes(b.originalAdmission()));out.writeByte(b.tag());writeEffect(out,b.slot());})));
        throw invalid();
    }

    public record Admit() implements Action {
        @Override public int tag() { return 1; }
    }

    /** A claim on one exact committed SQL REDO. It neither starts I/O nor publishes a head. */
    public record AdmitOrdinary(OrdinaryIcebergAppendClient.Owner owner, TransferObject originalRedo,
            long redoCommittedAt) implements Action {
        public AdmitOrdinary {
            Objects.requireNonNull(owner);
            Objects.requireNonNull(originalRedo);
            if (redoCommittedAt <= 0) throw invalid();
        }
        @Override public int tag() { return 4; }

        private byte[] body() {
            return encode(out -> {
                out.write(owner.body());
                originalRedo.encodeTo(out);
                out.writeLong(redoCommittedAt);
            });
        }
    }

    public static ByteString ordinaryOperation(Write write, AdmitOrdinary request) {
        var original=request.owner().write();
        var scope=original.scope();
        var id=write.identity();
        if (write.format()!=Format.ICEBERG || !write.owner().equals(original.owner())
                || !write.principal().equals(scope.principal()) || !write.fingerprint().equals(original.commitFingerprint())
                || write.baseHeadRevision()!=original.expectedHeadRevision() || !id.tenant().equals(scope.tenant())
                || !id.catalog().equals(scope.catalog()) || !id.schema().equals(scope.schema()) || !id.table().equals(scope.table())
                || !id.tableUuid().equals(scope.tableUuid()) || !id.deploymentIncarnation().equals(scope.catalogIncarnation())
                || id.deploymentRevision()!=original.catalogRevision() || !id.tableRoot().equals(request.owner().tableRoot())
                || !id.storageNamespaceSha256().equals(request.owner().base().revision().scopeSha256())) throw invalid();
        byte[] commitment=SourceCatalogIntentCodec.hash(ascii("PANGROVA-META-ORIGINAL-NATIVE-WRITE-V17\0"),
                encode(out->write(out,write)));
        return ByteString.copyFrom(SourceCatalogIntentCodec.hash(ascii("PANGROVA-META-ORDINARY-NATIVE-PENDING-REDO-V17\0"),
                encode(out->{out.write(commitment);out.write(request.body());})));
    }

    /** Private refresh original REDO only, never an ordinary publisher or provider START. */
    public record AdmitMaterialization(PrivateMaterializationNativeClient.Query query,TransferObject originalRedo,
            long freezeRevision,long redoCommittedAt) implements Action {
        public AdmitMaterialization{
            Objects.requireNonNull(query);Objects.requireNonNull(originalRedo);
            if(freezeRevision<=0||redoCommittedAt<=freezeRevision)throw invalid();
        }
        @Override public int tag(){return 8;}
        private byte[] body(){
            return encode(out->{out.write(query.body());originalRedo.encodeTo(out);out.writeLong(freezeRevision);out.writeLong(redoCommittedAt);});
        }
    }
    public static ByteString privateMaterializationOperation(Write write,AdmitMaterialization request){
        request.query().require(write);
        byte[] commitment=SourceCatalogIntentCodec.hash(ascii("PANGROVA-META-ORIGINAL-NATIVE-WRITE-V17\0"),
                encode(out->write(out,write)));
        return ByteString.copyFrom(SourceCatalogIntentCodec.hash(ascii("PANGROVA-META-PRIVATE-MATERIALIZATION-NATIVE-PENDING-REDO-V17\0"),
                encode(out->{out.write(commitment);out.write(request.body());})));
    }

    public record Publish(String expectedPreparationSha256) implements Action {
        public Publish { digestBytes(expectedPreparationSha256); }
        @Override public int tag() { return 2; }
    }

    public record AbortNeverDispatched(String expectedJournalSha256) implements Action {
        public AbortNeverDispatched { digestBytes(expectedJournalSha256); }
        @Override public int tag() { return ABORT_NEVER_DISPATCHED; }
    }

    public sealed interface Address permits OriginalName, WriteCheckpoint, GlobalNamePage, IcebergMembershipArchive {
        UUID reservation();
    }

    /** Exact two original compact authenticated paths, not an arbitrary URI or I/O grant. */
    public record OriginalName(UUID reservation, String nameClaimSha256, ByteString originalCompactProof)
            implements Address {
        public OriginalName {
            digestBytes(nameClaimSha256);
            if (originalCompactProof.size() != NAME_PROOF_BYTES) {
                throw invalid();
            }
            originalCompactProof = MetaWireCodec.snapshot(originalCompactProof);
        }

        @Override public ByteString originalCompactProof() {
            return MetaWireCodec.snapshot(originalCompactProof);
        }
    }

    public record WriteCheckpoint(UUID reservation) implements Address {}

    /** Private proof object, never a table data name, checkpoint page, or generic object route. */
    public record IcebergMembershipArchive(UUID reservation, String expectedCheckpointSha256) implements Address {
        public IcebergMembershipArchive {
            Objects.requireNonNull(reservation);
            digestBytes(expectedCheckpointSha256);
            if (expectedCheckpointSha256.equals("00".repeat(32))) throw invalid();
        }
    }

    public record GlobalNamePage(UUID reservation, String expectedGlobalCustodySha256) implements Address {
        public GlobalNamePage { digestBytes(expectedGlobalCustodySha256); }
    }

    public record Actor(String certificateSha256, String permanentProcessSha256, long enrollmentRevision) {
        public Actor {
            digestBytes(certificateSha256);
            digestBytes(permanentProcessSha256);
            if (enrollmentRevision <= 0) {
                throw invalid();
            }
        }
    }

    public sealed interface Effect permits ProviderAdmit, Acknowledge {
        RaftLogId originalCut();
        Actor provider();
        String claimSha256();
    }

    public record ProviderAdmit(RaftLogId originalCut, Actor provider, String claimSha256) implements Effect {
        public ProviderAdmit {
            originalCut = MetaWireCodec.snapshot(originalCut, RaftLogId.parser());
        }

        @Override public RaftLogId originalCut() { return originalCut.toBuilder().build(); }
    }

    /** A typed original native slot may be empty; generic immutable root/manifest guards are unchanged. */
    public record Acknowledge(RaftLogId originalCut, Actor provider, String claimSha256,
            ExactObjectRevision original, String contentSha256) implements Effect {
        public Acknowledge {
            originalCut = MetaWireCodec.snapshot(originalCut, RaftLogId.parser());
            Objects.requireNonNull(original);
            digestBytes(contentSha256);
        }

        @Override public RaftLogId originalCut() { return originalCut.toBuilder().build(); }
    }

    public record SlotEffect(Address address, String expectedJournalSha256, String expectedSlotSha256,
            Effect effect) implements Action {
        public SlotEffect {
            Objects.requireNonNull(address);
            Objects.requireNonNull(effect);
            digestBytes(expectedJournalSha256);
            digestBytes(expectedSlotSha256);
            digestBytes(effect.claimSha256());
        }
        @Override public int tag() { return effect instanceof ProviderAdmit ? PROVIDER_ADMIT : ACKNOWLEDGE; }
    }

    /** The actual immutable signed artifact from the original qualified signer, not re-signed or rebuilt by Java. */
    public record SignedArtifact(ByteString canonicalOriginalWire, ObjectRef original) {
        public SignedArtifact {
            Objects.requireNonNull(canonicalOriginalWire);
            Objects.requireNonNull(original);
            if (canonicalOriginalWire.size() > MAX_NATIVE_ORIGIN
                    || original.revision().sizeBytes() != canonicalOriginalWire.size()) {
                throw invalid();
            }
            canonicalOriginalWire = MetaWireCodec.snapshot(canonicalOriginalWire);
            var digest = Sha256Digests.sha256();
            digest.update(canonicalOriginalWire.asReadOnlyByteBuffer());
            if (!original.contentSha256().equals(HexFormat.of().formatHex(digest.digest()))) {
                throw invalid();
            }
        }

        @Override public ByteString canonicalOriginalWire() {
            return MetaWireCodec.snapshot(canonicalOriginalWire);
        }

        private byte[] signedBody(byte[] prefix, int maximum) {
            original.requireLimit(maximum);
            byte[] raw = canonicalOriginalWire.toByteArray();
            if (raw.length <= prefix.length || !Arrays.equals(raw, 0, prefix.length, prefix, 0, prefix.length)) {
                throw invalid();
            }
            return Arrays.copyOfRange(raw, prefix.length, raw.length);
        }
    }

    public sealed interface PolicyAction permits InitialPolicy, RefreshPolicy, ReserveOriginalObservation, WitnessOriginalBytes, WitnessFreshAllocation {}

    public record InitialPolicy(SignedArtifact originalOrigin) implements PolicyAction {}
    /** An original read-only inspection request. Neither action is installation. */
    public record ReserveOriginalObservation(SignedArtifact originalOrigin) implements PolicyAction {}
    /** A value to submit on the separate authenticated observer channel; not an admission. */
    public record WitnessFreshAllocation(String reservationSha256,long physicalRevision,ByteString originalOwners) implements PolicyAction {
        public WitnessFreshAllocation {
            digestBytes(reservationSha256);
            if(physicalRevision<=0 || originalOwners==null || originalOwners.isEmpty() || originalOwners.size()>32*1024) throw invalid();
        }
    }
    public record WitnessOriginalBytes(String reservationSha256, long reservationRevision, String physicalSha256)
            implements PolicyAction {
        public WitnessOriginalBytes {
            digestBytes(reservationSha256);
            digestBytes(physicalSha256);
            if (reservationRevision <= 0) throw invalid();
        }
    }

    public record RefreshPolicy(String expectedPolicySha256, String expectedGlobalCustodySha256)
            implements PolicyAction {
        public RefreshPolicy {
            digestBytes(expectedPolicySha256);
            digestBytes(expectedGlobalCustodySha256);
        }
    }

    public record PolicyInstall(String administratorCertificateSha256, long administratorEnrollmentRevision,
            SignedArtifact originalPolicy, String policySha256, String exclusiveNamespaceSha256, PolicyAction action) {
        public PolicyInstall {
            digestBytes(administratorCertificateSha256);
            digestBytes(policySha256);
            digestBytes(exclusiveNamespaceSha256);
            if (administratorEnrollmentRevision <= 0 || !originalPolicy.original().revision().objectKey()
                    .endsWith("/native-policy/" + policySha256 + ".bin")) {
                throw invalid();
            }
            Objects.requireNonNull(action);
        }
    }

    /** Wrap the exact original signed policy and selected action in the existing source command. */
    public static EncodedIntent originalPolicy(PolicyInstall policy, ByteString operation, Instant deadline) {
        byte[] bytes = policyBody(policy);
        if (inspection(policy) && !inspectionOperation(policy).equals(operation)) throw invalid();
        if (policy.action() instanceof RefreshPolicy && !refreshOperation(bytes).equals(operation)) throw invalid();
        return SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_QUALIFY_VALUE,
                operation, encode(out -> { out.writeByte(QUALIFY_NATIVE_POLICY); out.write(bytes); }), deadline);
    }

    static boolean inspection(PolicyInstall policy) {
        return policy.action() instanceof ReserveOriginalObservation || policy.action() instanceof WitnessOriginalBytes || policy.action() instanceof WitnessFreshAllocation;
    }

    /** The identical stable namespace operation consumed by Rust command 31/subtype 3. */
    public static ByteString inspectionOperation(PolicyInstall policy) {
        if (!inspection(policy)) throw invalid();
        return ByteString.copyFrom(SourceCatalogIntentCodec.hash(
                ascii("PANGROVA-META-NATIVE-ORIGIN-INSPECTION-V17\0"), policyBody(policy)));
    }

    public static ByteString freshInstallOperation(PolicyInstall policy){
        if (!(policy.action() instanceof InitialPolicy)) throw invalid();
        return ByteString.copyFrom(SourceCatalogIntentCodec.hash(ascii("PANGROVA-NATIVE-FRESH-INITIAL-INSTALL-V17\0"),policyBody(policy)));
    }

    /** The original administrator, signed policy, object version and both preconditions identify this refresh. */
    public static ByteString refreshOperation(PolicyInstall input) {
        if (!(input.action() instanceof RefreshPolicy)) throw invalid();
        return refreshOperation(policyBody(input));
    }

    private static ByteString refreshOperation(byte[] inspectionWire) {
        return ByteString.copyFrom(SourceCatalogIntentCodec.hash(
                ascii("PANGROVA-NATIVE-WRITER-REFRESH-V17\0"), inspectionWire));
    }

    static byte[] policyBody(PolicyInstall policy) {
        byte[] raw = encode(out -> {
            out.write(digestBytes(policy.administratorCertificateSha256()));
            out.writeLong(policy.administratorEnrollmentRevision());
            out.write(policy.originalPolicy().signedBody(POLICY_PREFIX, MAX_NATIVE_POLICY));
            ImmutableRootRefCodec.writeObject(out, policy.originalPolicy().original());
            if (policy.action() instanceof InitialPolicy initial) {
                out.writeByte(1);
                out.write(initial.originalOrigin().signedBody(ORIGIN_PREFIX, MAX_NATIVE_ORIGIN));
                ImmutableRootRefCodec.writeObject(out, initial.originalOrigin().original());
            } else if (policy.action() instanceof RefreshPolicy refresh) {
                out.writeByte(2);
                out.write(digestBytes(refresh.expectedPolicySha256()));
                out.write(digestBytes(refresh.expectedGlobalCustodySha256()));
            } else if (policy.action() instanceof ReserveOriginalObservation reserve) {
                out.writeByte(3);
                out.write(reserve.originalOrigin().signedBody(ORIGIN_PREFIX, MAX_NATIVE_ORIGIN));
                ImmutableRootRefCodec.writeObject(out, reserve.originalOrigin().original());
            } else if (policy.action() instanceof WitnessOriginalBytes witness) {
                out.writeByte(4);
                out.write(digestBytes(witness.reservationSha256()));
                out.writeLong(witness.reservationRevision());
                out.write(digestBytes(witness.physicalSha256()));
            } else if(policy.action() instanceof WitnessFreshAllocation fresh){
                out.writeByte(5);
                out.write(digestBytes(fresh.reservationSha256()));
                out.writeLong(fresh.physicalRevision());
                out.writeShort(fresh.originalOwners().size());
                fresh.originalOwners().writeTo(out);
            } else {
                throw invalid();
            }
        });
        if (inspection(policy) && raw.length > 60 * 1024) throw invalid();
        return raw;
    }

    /** Encode one exact original managed native action, not an I/O grant. */
    public static EncodedIntent original(Write write, Action action, ByteString operation, Instant deadline) {
        if((action instanceof NativeControl || action instanceof BoundEffect) && !nativeOperation(write,action).equals(operation))throw invalid();
        if (action instanceof AdmitOrdinary ordinary && !ordinaryOperation(write,ordinary).equals(operation)) throw invalid();
        if(action instanceof AdmitMaterialization privateWrite&&!privateMaterializationOperation(write,privateWrite).equals(operation))throw invalid();
        return SourcePublicationIntentCodec.command(
                SourceIntentKind.SOURCE_INTENT_KIND_MANAGED_FORMAT_VALUE, operation, encode(out -> {
                    write(out, write);
                    out.writeByte(action.tag());
                    if (action instanceof AdmitOrdinary ordinary) {
                        out.write(ordinary.body());
                    } else if(action instanceof AdmitMaterialization privateWrite){
                        out.write(privateWrite.body());
                    } else if (action instanceof Publish publish) {
                        out.write(digestBytes(publish.expectedPreparationSha256()));
                    } else if (action instanceof AbortNeverDispatched abort) {
                        out.write(digestBytes(abort.expectedJournalSha256()));
                    } else if(action instanceof NativeControl control){out.write(control.body());
                    } else if(action instanceof BoundEffect b){out.writeByte(0xa5);out.write(digestBytes(b.originalAdmission()));writeEffect(out,b.slot());
                    } else if (action instanceof SlotEffect slot) {
                        writeEffect(out, slot);
                    }
                }), deadline);
    }

    /** Same stable table/root owner as Rust ManagedFormatIdentity::stable_identity; not an authorization. */
    public static String stableTable(Write w){
        var id=w.identity();
        var body=encode(out->{
            out.writeByte(w.format().tag());
            for(String part:List.of(id.catalog(),id.deploymentIncarnation(),id.tenant(),id.tableRoot()))text(out,part,MAX_TEXT);
            uuid(out,id.tableUuid());out.write(digestBytes(id.storageNamespaceSha256()));frame(out,id.nativeCatalogNamespaceId().toByteArray());
        });
        return java.util.HexFormat.of().formatHex(SourceCatalogIntentCodec.hash(ascii("PANGROVA-META-MANAGED-FORMAT-STABLE-OWNER-V1\0"),body));
    }
    static String membershipKey(Write w){
        return java.net.URI.create(w.proofNamespace().rootUri()).getPath().substring(1)+"/native-membership/"+stableTable(w)+"/"+w.fingerprint()+".bin";
    }
    static void write(DataOutputStream out, Write write) throws IOException {
        out.writeByte(write.format().tag());
        var identity = write.identity();
        for (String part : List.of(identity.tenant(), identity.catalog(), identity.schema(), identity.table())) {
            text(out, part, MAX_OBJECT_TEXT);
        }
        text(out, identity.deploymentIncarnation(), MAX_TEXT);
        out.writeLong(identity.deploymentRevision());
        uuid(out, identity.tableUuid());
        text(out, identity.tableRoot(), MAX_TEXT);
        out.write(digestBytes(identity.storageNamespaceSha256()));
        frame(out, identity.nativeCatalogNamespaceId.toByteArray());
        var namespace = write.proofNamespace();
        text(out, namespace.rootUri(), MAX_TEXT);
        out.write(digestBytes(namespace.providerScopeSha256()));
        out.write(digestBytes(namespace.exclusiveNamespaceSha256()));
        out.write(digestBytes(namespace.signedPolicySha256()));
        ImmutableRootRefCodec.writeObject(out, namespace.originalSignedPolicy());
        var owner = write.owner();
        var anchor = owner.anchor();
        for (String part : List.of(anchor.executionId(), anchor.ownerId(), anchor.ownerIncarnation())) {
            text(out, part, MAX_TEXT);
        }
        out.writeLong(anchor.fencingToken());
        out.write(digestBytes(owner.coordinatorCertificate()));
        out.writeLong(owner.enrollmentRevision());
        text(out, write.principal(), MAX_TEXT);
        for (String digest : List.of(write.fingerprint(), write.subjectAttestationSha256(),
                write.queryAdmissionSha256(),
                write.authorizationReceiptSha256(), write.declarationSha256(), write.electedFragmentsSha256(),
                write.writeOutputBindingSha256(), write.baseHeadSha256())) {
            out.write(digestBytes(digest));
        }
        out.writeLong(write.baseHeadRevision());
    }

    static void writeAddress(DataOutputStream out, Address address) throws IOException {
        out.writeByte(address instanceof OriginalName ? 1 : address instanceof WriteCheckpoint ? 2 : address instanceof IcebergMembershipArchive ? 4 : GLOBAL_NAME_PAGE);
        uuid(out, address.reservation());
        if (address instanceof OriginalName name) {
            out.write(digestBytes(name.nameClaimSha256()));
            name.originalCompactProof.writeTo(out);
        } else if (address instanceof IcebergMembershipArchive archive) {
            out.write(digestBytes(archive.expectedCheckpointSha256()));
        } else if (address instanceof GlobalNamePage page) {
            out.write(digestBytes(page.expectedGlobalCustodySha256()));
        }
    }
    private static void writeEffect(DataOutputStream out, SlotEffect slot) throws IOException {
        writeAddress(out,slot.address());
        out.write(digestBytes(slot.expectedJournalSha256()));
        out.write(digestBytes(slot.expectedSlotSha256()));
        var effect = slot.effect();
        var cut = effect.originalCut();
        if (!cut.hasTerm() || !cut.hasNodeId() || !cut.hasIndex() || cut.getIndex() == 0) {
            throw invalid();
        }
        out.writeLong(cut.getTerm());
        out.writeLong(cut.getNodeId());
        out.writeLong(cut.getIndex());
        out.write(digestBytes(effect.provider().certificateSha256()));
        out.write(digestBytes(effect.provider().permanentProcessSha256()));
        out.writeLong(effect.provider().enrollmentRevision());
        out.write(digestBytes(effect.claimSha256()));
        if (effect instanceof Acknowledge ack) {
            var original = ack.original();
            out.writeByte(switch (original.provider()) {
                case S3 -> 1;
                case OSS -> 2;
                default -> throw invalid();
            });
            out.write(digestBytes(original.scopeSha256()));
            text(out, original.objectKey(), MAX_OBJECT_TEXT);
            text(out, original.versionId(), MAX_OBJECT_TEXT);
            out.writeLong(original.sizeBytes());
            out.write(digestBytes(ack.contentSha256()));
        }
    }

    private static void uuid(DataOutputStream out, UUID value) throws IOException {
        Objects.requireNonNull(value);
        out.writeLong(value.getMostSignificantBits());
        out.writeLong(value.getLeastSignificantBits());
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid exact original managed format intent");
    }
}
