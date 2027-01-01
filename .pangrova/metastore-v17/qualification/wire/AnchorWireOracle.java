import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Descriptors.FieldDescriptor;
import java.io.ByteArrayOutputStream;
import java.util.function.UnaryOperator;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.meta.v1.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;

/** Test-only candidate validator; no authority is created by validation. */
public final class AnchorWireOracle {
    static final int MAX_WIRE_BYTES = 16_384; // Candidate bound; not a frozen production limit.
    static final long OWNER_EPOCH = Long.MIN_VALUE + 3;
    static final long APPLIED = Long.MIN_VALUE + 10;
    static final String ID = "exec-执行-𝄞";
    static final String OWNER = " coordinator 1 ";
    static final String INC = "old-ß";
    static void require(boolean v) { if (!v) throw new IllegalArgumentException("invalid candidate contract"); }
    static ByteString bytes(String s) { return ByteString.copyFromUtf8(s); }
    static AnchorInstant time(long sec, int nano) { return AnchorInstant.newBuilder().setEpochSecond(sec).setNano(nano).build(); }
    static Instant instant(AnchorInstant value) {
        require(value.hasEpochSecond() && value.hasNano() && value.getNano() >= 0 && value.getNano() < 1_000_000_000);
        try { return Instant.ofEpochSecond(value.getEpochSecond(), value.getNano()); }
        catch (java.time.DateTimeException ex) { throw new IllegalArgumentException(ex); }
    }
    static void id(String s) { require(!s.isBlank() && StandardCharsets.UTF_8.newEncoder().canEncode(s) && s.getBytes(StandardCharsets.UTF_8).length <= 4096); }
    static void opaque(ByteString b) { require(!b.isEmpty() && b.size() <= 128); }
    static void route(ReadRoute r) {
        opaque(r.getClusterIncarnation()); opaque(r.getGroupId()); opaque(r.getScopeId());
        require(r.hasOwnerEpoch() && r.getOwnerEpoch()!=0 && r.hasDirectoryRevision() && r.getDirectoryRevision()!=0 && r.hasAuthorityEpoch() && r.getAuthorityEpoch()!=0);
    }
    static void request(ReadCurrentExecutionAnchorRequest r) {
        require(r.hasRoute() && r.hasAbsoluteDeadline()); route(r.getRoute()); id(r.getExecutionId()); instant(r.getAbsoluteDeadline());
        require(!r.hasMinimumAppliedRevision() || r.getMinimumAppliedRevision()!=0);
    }
    static ExecutionAnchor original(CurrentExecutionAnchor v) {
        id(v.getExecutionId()); id(v.getOwnerId()); id(v.getOwnerIncarnation());
        require(v.hasFencingToken() && v.hasAcquiredAt() && v.hasExpiresAt());
        return new ExecutionAnchor(v.getExecutionId(),v.getOwnerId(),v.getOwnerIncarnation(),v.getFencingToken(),instant(v.getAcquiredAt()),instant(v.getExpiresAt()));
    }
    static String response(ReadCurrentExecutionAnchorRequest q, ReadCurrentExecutionAnchorResponse r) {
        request(q);
        if (r.hasUnavailable()) {
            int reason=r.getUnavailable().getReasonValue(); require(reason>=1 && reason<=5); return "unavailable";
        }
        require(r.hasObservation()); var o=r.getObservation();
        require(o.getExecutionId().equals(q.getExecutionId()) && o.hasRoute() && o.getRoute().equals(q.getRoute()) && o.hasAppliedRevision() && o.getAppliedRevision()!=0 && o.hasObservedAt());
        require(!q.hasMinimumAppliedRevision() || Long.compareUnsigned(o.getAppliedRevision(),q.getMinimumAppliedRevision())>=0);
        Instant observed=instant(o.getObservedAt()); require(observed.isBefore(instant(q.getAbsoluteDeadline())));
        if (o.hasAbsent()) return "absent";
        require(o.hasLive()); ExecutionAnchor a=original(o.getLive());
        require(a.executionId().equals(q.getExecutionId()) && !a.acquiredAt().isAfter(observed) && a.expiresAt().isAfter(observed));
        return "live";
    }
    static ReadRoute baseRoute() { return ReadRoute.newBuilder().setClusterIncarnation(bytes("cluster\u0000A")).setGroupId(bytes("group-A")).setScopeId(bytes("scope-β")).setOwnerEpoch(OWNER_EPOCH).setDirectoryRevision(-2L).setAuthorityEpoch(9).build(); }
    static ReadCurrentExecutionAnchorRequest baseRequest() { return ReadCurrentExecutionAnchorRequest.newBuilder().setRoute(baseRoute()).setExecutionId(ID).setAbsoluteDeadline(time(1798110000L,123456790)).setMinimumAppliedRevision(APPLIED).build(); }
    static CurrentExecutionAnchor anchor() { return CurrentExecutionAnchor.newBuilder().setExecutionId(ID).setOwnerId(OWNER).setOwnerIncarnation(INC).setFencingToken(Long.MAX_VALUE).setAcquiredAt(time(1798100000L,123456788)).setExpiresAt(time(1798100000L,123456790)).build(); }
    static CurrentAnchorObservation observation() { return CurrentAnchorObservation.newBuilder().setRoute(baseRoute()).setAppliedRevision(APPLIED).setObservedAt(time(1798100000L,123456789)).setLive(anchor()).setExecutionId(ID).build(); }
    static ReadCurrentExecutionAnchorResponse response(CurrentAnchorObservation o) { return ReadCurrentExecutionAnchorResponse.newBuilder().setObservation(o).build(); }
    static void noUnknown(Message m) {
        require(m.getUnknownFields().asMap().isEmpty());
        for (var entry : m.getAllFields().entrySet()) {
            if (entry.getKey().getJavaType()!=FieldDescriptor.JavaType.MESSAGE) continue;
            if (entry.getKey().isRepeated()) for (Object v:(List<?>)entry.getValue()) noUnknown((Message)v);
            else noUnknown((Message)entry.getValue());
        }
    }
    static void canonical(Message m,byte[] wire) { noUnknown(m); require(Arrays.equals(m.toByteArray(),wire)); }
    static byte[] append(byte[] a,byte[] b) { var r=Arrays.copyOf(a,a.length+b.length); System.arraycopy(b,0,r,a.length,b.length);return r; }
    static byte[] unknown(byte[] b) { return append(b,new byte[]{(byte)0xa0,0x06,0x01}); }
    static int[] firstLength(byte[] b) { require(b.length>1 && b[0]==0x0a); int end=1,len=0,shift=0; while (true) { require(end<b.length && shift<28);int x=b[end++]&255;len|=(x&127)<<shift;if((x&128)==0)break;shift+=7; } require(len<=b.length-end);return new int[]{end,len}; }
    static byte[] varint(int x) { var out=new ByteArrayOutputStream(); do {int v=x&127;x>>>=7;out.write(x==0?v:v|128);}while(x!=0);return out.toByteArray(); }
    static byte[] mutateFirst(byte[] b,UnaryOperator<byte[]> f) { var bounds=firstLength(b); int end=bounds[0],len=bounds[1];var inner=f.apply(Arrays.copyOfRange(b,end,end+len));return append(append(append(new byte[]{0x0a},varint(inner.length)),inner),Arrays.copyOfRange(b,end+len,b.length)); }
    static byte[] nonminimalAuthorityEpoch(byte[] b) { require(b.length>=2 && b[b.length-2]==0x30 && b[b.length-1]==0x09);return append(Arrays.copyOf(b,b.length-1),new byte[]{(byte)0x89,0x00}); }
    static byte[] reorderFirst(byte[] b) { var bounds=firstLength(b);int x=bounds[0]+bounds[1];return append(Arrays.copyOfRange(b,x,b.length),Arrays.copyOfRange(b,0,x)); }
    static Vector raw(String n,String kind,byte[] b) {return new Vector(n,kind,"reject",b);}
    record Vector(String name,String kind,String expected,byte[] wire) {}
    static Vector q(String n,String expected,ReadCurrentExecutionAnchorRequest q) { return new Vector(n,"q",expected,q.toByteArray()); }
    static Vector r(String n,String expected,CurrentAnchorObservation o) { return new Vector(n,"r",expected,response(o).toByteArray()); }
    static Vector r(String n,String expected,ReadCurrentExecutionAnchorResponse o) { return new Vector(n,"r",expected,o.toByteArray()); }
    static List<Vector> vectors() {
        var q=baseRequest(); var o=observation(); var a=anchor(); var route=baseRoute();
        return List.of(
            q("request-high-uint64","request",q),
            q("request-no-minimum","request",q.toBuilder().clearMinimumAppliedRevision().build()),
            q("request-epoch-zero-with-nano-zero","request",q.toBuilder().setAbsoluteDeadline(time(0,0)).build()),
            q("request-negative-seconds","request",q.toBuilder().setAbsoluteDeadline(time(-1,999999999)).build()),
            q("request-no-route","reject",q.toBuilder().clearRoute().build()),
            q("request-empty-scope","reject",q.toBuilder().setRoute(route.toBuilder().clearScopeId()).build()),
            q("request-oversize-scope","reject",q.toBuilder().setRoute(route.toBuilder().setScopeId(ByteString.copyFrom(new byte[129]))).build()),
            q("request-oversize-execution-id","reject",q.toBuilder().setExecutionId("x".repeat(4097)).build()),
            q("request-oversize-raw-frame","reject",q.toBuilder().setExecutionId("x".repeat(MAX_WIRE_BYTES)).build()),
            q("request-zero-owner-epoch","reject",q.toBuilder().setRoute(route.toBuilder().setOwnerEpoch(0)).build()),
            q("request-no-authority-epoch","reject",q.toBuilder().setRoute(route.toBuilder().clearAuthorityEpoch()).build()),
            q("request-zero-minimum","reject",q.toBuilder().setMinimumAppliedRevision(0).build()),
            q("request-missing-nano","reject",q.toBuilder().setAbsoluteDeadline(AnchorInstant.newBuilder().setEpochSecond(1)).build()),
            q("request-invalid-nano","reject",q.toBuilder().setAbsoluteDeadline(time(1,1000000000)).build()),
            q("request-blank-execution","reject",q.toBuilder().setExecutionId("\u2003\u001c").build()),
            q("request-nbsp-kept","request",q.toBuilder().setExecutionId("\u00a0").build()),
            new Vector("request-invalid-utf8","q","reject",new byte[]{0x12,0x01,(byte)0xff}),
            raw("request-unknown-outer","q",unknown(q.toByteArray())),
            raw("request-unknown-nested-route","q",mutateFirst(q.toByteArray(),AnchorWireOracle::unknown)),
            raw("request-duplicate-route","q",append(q.toByteArray(),Arrays.copyOfRange(q.toByteArray(),0,firstLength(q.toByteArray())[0]+firstLength(q.toByteArray())[1]))),
            raw("request-reordered-fields","q",reorderFirst(q.toByteArray())),
            raw("request-nonminimal-varint","q",mutateFirst(q.toByteArray(),AnchorWireOracle::nonminimalAuthorityEpoch)),
            r("live-exact-nanos-signed-max","live",o),
            r("authoritative-absent","absent",o.toBuilder().setAbsent(CurrentAnchorAbsent.getDefaultInstance()).build()),
            r("absent-missing-request-identity","reject",o.toBuilder().setAbsent(CurrentAnchorAbsent.getDefaultInstance()).clearExecutionId().build()),
            r("absent-wrong-request-identity","reject",o.toBuilder().setAbsent(CurrentAnchorAbsent.getDefaultInstance()).setExecutionId("other").build()),
            raw("response-unknown-outer","r",unknown(response(o).toByteArray())),
            raw("response-unknown-observation","r",mutateFirst(response(o).toByteArray(),AnchorWireOracle::unknown)),
            raw("response-unknown-nested-route","r",mutateFirst(response(o).toByteArray(),b->mutateFirst(b,AnchorWireOracle::unknown))),
            raw("response-duplicate-oneof","r",append(response(o).toByteArray(),ReadCurrentExecutionAnchorResponse.newBuilder().setUnavailable(CurrentAnchorUnavailable.newBuilder().setReason(CurrentAnchorUnavailable.Reason.NO_QUORUM)).build().toByteArray())),
            r("no-quorum-not-absence","unavailable",ReadCurrentExecutionAnchorResponse.newBuilder().setUnavailable(CurrentAnchorUnavailable.newBuilder().setReason(CurrentAnchorUnavailable.Reason.NO_QUORUM)).build()),
            r("stale-route-not-absence","unavailable",ReadCurrentExecutionAnchorResponse.newBuilder().setUnavailable(CurrentAnchorUnavailable.newBuilder().setReason(CurrentAnchorUnavailable.Reason.STALE_ROUTE)).build()),
            r("unknown-failure-enum","reject",ReadCurrentExecutionAnchorResponse.newBuilder().setUnavailable(CurrentAnchorUnavailable.newBuilder().setReasonValue(99)).build()),
            r("missing-result","reject",ReadCurrentExecutionAnchorResponse.getDefaultInstance()),
            r("missing-value","reject",o.toBuilder().clearValue().build()),
            r("wrong-group","reject",o.toBuilder().setRoute(route.toBuilder().setGroupId(bytes("group-B"))).build()),
            r("wrong-cluster-incarnation","reject",o.toBuilder().setRoute(route.toBuilder().setClusterIncarnation(bytes("other-cluster"))).build()),
            r("wrong-scope-id","reject",o.toBuilder().setRoute(route.toBuilder().setScopeId(bytes("other-scope"))).build()),
            r("wrong-owner-epoch","reject",o.toBuilder().setRoute(route.toBuilder().setOwnerEpoch(OWNER_EPOCH+1)).build()),
            r("wrong-authority-epoch","reject",o.toBuilder().setRoute(route.toBuilder().setAuthorityEpoch(10)).build()),
            r("wrong-directory-revision","reject",o.toBuilder().setRoute(route.toBuilder().setDirectoryRevision(-1L)).build()),
            r("missing-revision","reject",o.toBuilder().clearAppliedRevision().build()),
            r("zero-revision","reject",o.toBuilder().setAppliedRevision(0).build()),
            r("revision-unsigned-regression","reject",o.toBuilder().setAppliedRevision(Long.MAX_VALUE).build()),
            r("live-wrong-execution","reject",o.toBuilder().setLive(a.toBuilder().setExecutionId("other")).build()),
            r("token-missing","reject",o.toBuilder().setLive(a.toBuilder().clearFencingToken()).build()),
            r("response-oversize-raw-frame","reject",o.toBuilder().setLive(a.toBuilder().setOwnerId("x".repeat(MAX_WIRE_BYTES))).build()),
            r("token-zero","reject",o.toBuilder().setLive(a.toBuilder().setFencingToken(0)).build()),
            r("token-negative-not-unsigned","reject",o.toBuilder().setLive(a.toBuilder().setFencingToken(-1)).build()),
            r("expires-at-observation","reject",o.toBuilder().setLive(a.toBuilder().setExpiresAt(o.getObservedAt())).build()),
            r("acquired-after-observation","reject",o.toBuilder().setLive(a.toBuilder().setAcquiredAt(time(1798100000L,123456790)).setExpiresAt(time(1798100000L,123456791))).build()),
            r("observation-at-deadline","reject",o.toBuilder().setObservedAt(q.getAbsoluteDeadline()).setAbsent(CurrentAnchorAbsent.getDefaultInstance()).build()),
            r("missing-observed-at","reject",o.toBuilder().clearObservedAt().build()),
            r("nanos-overflow","reject",o.toBuilder().setLive(a.toBuilder().setExpiresAt(time(1798100000L,1000000000))).build())
        );
    }
    static String check(Vector v) throws Exception {
        try {
            require(v.wire().length<=MAX_WIRE_BYTES);
            if (v.kind().equals("q")) { var q=ReadCurrentExecutionAnchorRequest.parseFrom(v.wire()); canonical(q,v.wire()); request(q); return "request"; }
            var r=ReadCurrentExecutionAnchorResponse.parseFrom(v.wire()); canonical(r,v.wire()); return response(baseRequest(),r);
        } catch (IllegalArgumentException|InvalidProtocolBufferException ex) { return "reject"; }
    }
    public static void main(String[] args) throws Exception {
        var expected=vectors(); var lines=new ArrayList<String>();
        for (var v:expected) { var result=check(v); if (!result.equals(v.expected())) throw new AssertionError(v.name()+" got "+result); lines.add(v.name()+"\t"+v.kind()+"\t"+v.expected()+"\t"+(v.wire().length==0?"-":HexFormat.of().formatHex(v.wire()))); }
        if (args[0].equals("write")) Files.write(Path.of(args[1]),lines,StandardCharsets.UTF_8);
        else {
            var actual=Files.readAllLines(Path.of(args[1]),StandardCharsets.UTF_8); require(actual.size()==expected.size());
            for (int i=0;i<actual.size();i++) { var f=actual.get(i).split("\t",-1); var v=expected.get(i); require(f.length==4 && f[0].equals(v.name()) && f[1].equals(v.kind()) && f[2].equals(v.expected())); var wire=f[3].equals("-")?new byte[0]:HexFormat.of().parseHex(f[3]); require(check(new Vector(f[0],f[1],f[2],wire)).equals(f[2])); if (!f[2].equals("reject")) require(Arrays.equals(v.wire(),wire)); }
            var decoded=original(anchor()); require(decoded.fencingToken()==Long.MAX_VALUE && decoded.expiresAt().getNano()==123456790 && decoded.ownerId().equals(OWNER));
        }
        System.out.println("Java original-anchor candidate vectors PASS "+expected.size()+"/"+expected.size());
    }
}
