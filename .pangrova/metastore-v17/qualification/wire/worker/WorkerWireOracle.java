import com.google.protobuf.*;
import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.pangrova.protocol.meta.v1.*;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.testing.testkit.function.ActualNativeCatalogue;

/** Evidence-only generated wire fixture; not authorized registry implementation. */
public final class WorkerWireOracle {
    static final long GENERATION=Long.MIN_VALUE+3, REVISION=Long.MIN_VALUE+10, TOKEN=Long.MAX_VALUE;
    static final String DOMAIN="00000000-0000-0000-0000-000000000001", INC="00000000-0000-0000-0000-000000000002";
    static String inventory=exactCurrentInventory();
    static String exactCurrentInventory(){
        var value=ActualNativeCatalogue.inventory();
        byte[] canonical=org.pangrova.protocol.descriptor.CanonicalProtocolDescriptors.sha256();
        String actual=java.util.HexFormat.of().formatHex(canonical);
        if(!actual.equals("f2c3a8c15e062f0d6cb82aaf8d9a5753040f11fe358a0773b4d90546ddf0ed1d")
                || !value.getProtocol().getDescriptorSetSha256().equals(com.google.protobuf.ByteString.copyFrom(canonical))){
            throw new AssertionError("Current original Worker capability descriptor mismatch");
        }
        return CapabilityInventoryCodec.encode(value);
    }
    static void require(boolean ok){if(!ok)throw new IllegalArgumentException("fixture mismatch");}
    static void text(String value,int cap){require(!value.isBlank()&&value.getBytes(StandardCharsets.UTF_8).length<=cap);}
    static void uuid(String value){require(UUID.fromString(value).toString().equals(value));}
    static void identity(FixtureWorkerIdentity value){text(value.getWorkerId(),4096);uuid(value.getAdmissionDomainId());uuid(value.getIncarnationId());}
    static void range(int port){require(port>=0&&port<=65535);}
    static void unknown(Message message){
        require(message.getUnknownFields().asMap().isEmpty());
        for(var entry:message.getAllFields().entrySet()){
            if(entry.getKey().getJavaType()!=Descriptors.FieldDescriptor.JavaType.MESSAGE)continue;
            if(entry.getKey().isRepeated())for(Object child:(List<?>)entry.getValue())unknown((Message)child);
            else unknown((Message)entry.getValue());
        }
    }
    static void registration(FixtureRegistration r){
        require(r.hasIdentity());identity(r.getIdentity());text(r.getHost(),253);
        require(r.getHost().matches("^[a-zA-Z0-9][a-zA-Z0-9.\\-]*$"));
        require(r.hasHttpPort()&&r.hasTransportPort()&&r.hasResultPort()&&r.hasCopyTlsPort()&&r.hasProtocolVersion()&&r.getProtocolVersion()==2&&r.hasCdcIngestSupported());
        range(r.getHttpPort());range(r.getTransportPort());range(r.getResultPort());range(r.getCopyTlsPort());
        // Fixture byte check uses actual original inventory parser, not dummy capability.
        CapabilityInventoryCodec.decode(r.getCapabilityInventoryBase64());
        require(r.getCapabilityInventoryBase64().length()<=4194304);
        require(r.toBuilder().clearCapabilityInventoryBase64().build().getSerializedSize()<=1048576);
        String mode=null,provider=null;
        if(r.hasShuffle()){
            mode=r.getShuffle().getMode();provider=r.getShuffle().hasProvider()?r.getShuffle().getProvider():null;
            new org.pangrova.coordination.api.membership.WorkerShuffleDeployment(mode,provider);
        }
        org.pangrova.common.file.StagePreparationCapability stage=null;
        if(r.hasStage()){
            var v=r.getStage();require(v.hasMaxSourceBytes()&&r.getCopyTlsPort()!=0);
            require(v.getAllowedMimeTypesList().equals(v.getAllowedMimeTypesList().stream().distinct().sorted().toList()));
            stage=new org.pangrova.common.file.StagePreparationCapability(
                 org.pangrova.common.enums.StagePublicationMode.valueOf(v.getMode()),v.getBackendSha256(),v.getMaxSourceBytes(),Set.copyOf(v.getAllowedMimeTypesList()));
        }
        var source=new WorkerRegistrationRequest(r.getIdentity().getWorkerId(),r.getHost(),r.getHttpPort(),r.getTransportPort(),r.getResultPort(),
            r.getProtocolVersion(),r.hasRackId()?r.getRackId():null,r.getDataLocalityList(),mode,r.getCapabilityInventoryBase64(),r.getCopyTlsPort(),
            new WorkerExecutionIdentity(r.getIdentity().getAdmissionDomainId(),r.getIdentity().getIncarnationId()),provider,r.getCdcIngestSupported(),stage);
        source.requireBoundedMetadata(new com.fasterxml.jackson.databind.ObjectMapper());
    }
    static void membership(FixtureMembership v){
        require(v.hasRegistration()&&v.hasGeneration()&&v.getGeneration()!=0&&v.hasFencingToken()&&v.getFencingToken()>0&&
           v.hasRevision()&&v.getRevision()!=0&&v.hasRegisteredAt()&&v.hasCommittedExpiresAt()&&v.getLifecycleValue()>=1&&v.getLifecycleValue()<=4);
        registration(v.getRegistration());
        require(AnchorWireOracle.instant(v.getCommittedExpiresAt()).isAfter(AnchorWireOracle.instant(v.getRegisteredAt())));
    }
    static boolean expected(FixtureWorkerIdentity id,long generation,long token){identity(id);return id.equals(id())&&generation==GENERATION&&token==TOKEN;}
    static String telemetry(FixtureTelemetry v){
        require(v.hasExpectedIdentity()&&v.hasExpectedGeneration()&&v.getExpectedGeneration()!=0&&v.hasExpectedToken()&&v.getExpectedToken()>0);
        text(v.getMemoryPressure(),128);require(v.hasCpuUtilization()&&Double.isFinite(v.getCpuUtilization())&&v.getCpuUtilization()>=0&&v.getCpuUtilization()<=1);
        require(v.hasInFlightCount()&&v.getInFlightCount()>=0&&v.hasAvailableMemoryBytes()&&v.getAvailableMemoryBytes()>=0&&v.hasObservedAt());
        AnchorWireOracle.instant(v.getObservedAt());require(!v.hasCacheSummary()||v.getCacheSummary().getPathsCount()<=100);
        if(v.hasCacheSummary())for(String path:v.getCacheSummary().getPathsList())text(path,4096);
        return expected(v.getExpectedIdentity(),v.getExpectedGeneration(),v.getExpectedToken())?"soft":"fenced";
    }
    static String renew(FixtureRenew v){
        require(v.hasExpectedIdentity()&&v.hasExpectedGeneration()&&v.getExpectedGeneration()!=0&&v.hasExpectedToken()&&v.getExpectedToken()>0);
        require(!v.getOperationId().isEmpty()&&v.getOperationId().size()<=128&&v.getRequestDigest().size()==32);
        return expected(v.getExpectedIdentity(),v.getExpectedGeneration(),v.getExpectedToken())?"eligible":"fenced";
    }
    static void discovery(FixtureDiscovery v){
        require(v.hasRoute());AnchorWireOracle.route(v.getRoute());require(v.getRoute().equals(AnchorWireOracle.baseRoute()));
        require(v.hasRevision()&&v.getRevision()!=0&&v.hasWatch()&&v.hasMaxMembers()&&v.getMaxMembers()>0&&v.getMaxMembers()<=128&&v.getContinuation().size()<=128);
        require(!v.getWatch()||v.getContinuation().isEmpty());
    }
    static String observation(FixtureObservation v){
        return switch(v.getOutcomeCase()){
            case ABSENT -> {
                var a=v.getAbsent(); require(a.hasRoute()&&a.getRoute().equals(AnchorWireOracle.baseRoute())&&a.hasAppliedRevision()&&a.getAppliedRevision()==REVISION&&a.getWorkerId().equals(id().getWorkerId())); yield "absent";
            }
            case FENCED -> {
                var a=v.getFenced();require(a.hasRoute()&&a.getRoute().equals(AnchorWireOracle.baseRoute())&&a.hasAppliedRevision()&&a.getAppliedRevision()==REVISION&&a.hasExpectedIdentity());identity(a.getExpectedIdentity());require(a.getExpectedIdentity().equals(id())&&a.hasExpectedGeneration()&&a.getExpectedGeneration()==GENERATION&&a.hasExpectedToken()&&a.getExpectedToken()==TOKEN);yield "fenced";
            }
            case UNKNOWN -> "unknown";case RESYNC -> "resync";
            case PAGE -> {
                var p=v.getPage();require(p.hasRoute());AnchorWireOracle.route(p.getRoute());
                require(p.getRoute().equals(AnchorWireOracle.baseRoute())&&p.hasAppliedRevision()&&p.getAppliedRevision()==REVISION&&p.getMembersCount()<=128&&p.getNextContinuation().size()<=128);
                var seen=new HashSet<String>();
                for(var m:p.getMembersList()){membership(m);require(Long.compareUnsigned(m.getRevision(),p.getAppliedRevision())<=0&&seen.add(m.getRegistration().getIdentity().getWorkerId()));}
                yield "page";
            }
            default -> throw new IllegalArgumentException("missing observation");
        };
    }
    static String validate(byte[] raw){
        try {
            require(raw.length<=5242906);
            var f=WorkerContractFixture.parseFrom(raw);unknown(f);require(Arrays.equals(raw,f.toByteArray()));
            return switch(f.getValueCase()){
                case MEMBERSHIP -> {membership(f.getMembership());yield "member";}
                case TELEMETRY -> telemetry(f.getTelemetry());case RENEW -> renew(f.getRenew());
                case DISCOVERY -> {discovery(f.getDiscovery());yield "discovery";}
                case OBSERVATION -> observation(f.getObservation());
                default -> throw new IllegalArgumentException("missing fixture");
            };
        }catch(Exception e){return "reject";}
    }
    static FixtureWorkerIdentity id(){return FixtureWorkerIdentity.newBuilder().setWorkerId("worker-test").setAdmissionDomainId(DOMAIN).setIncarnationId(INC).build();}
    static FixtureRegistration registration(){return FixtureRegistration.newBuilder().setIdentity(id()).setHost("worker-test.example").setHttpPort(8210).setTransportPort(8211).setResultPort(0).setCopyTlsPort(0).setProtocolVersion(2).setCapabilityInventoryBase64(inventory).setCdcIngestSupported(false).build();}
    static FixtureMembership member(){return FixtureMembership.newBuilder().setRegistration(registration()).setGeneration(GENERATION).setFencingToken(TOKEN).setRevision(REVISION).setRegisteredAt(AnchorWireOracle.time(1000,10)).setCommittedExpiresAt(AnchorWireOracle.time(1060,10)).setLifecycle(FixtureMembership.Lifecycle.READY).build();}
    static FixtureTelemetry soft(){return FixtureTelemetry.newBuilder().setExpectedIdentity(id()).setExpectedGeneration(GENERATION).setExpectedToken(TOKEN).setMemoryPressure("NONE").setCpuUtilization(0).setInFlightCount(0).setAvailableMemoryBytes(4096).setObservedAt(AnchorWireOracle.time(1001,0)).build();}
    static FixtureRenew renew(){return FixtureRenew.newBuilder().setExpectedIdentity(id()).setExpectedGeneration(GENERATION).setExpectedToken(TOKEN).setOperationId(ByteString.copyFromUtf8("op-1")).setRequestDigest(ByteString.copyFrom(new byte[32])).build();}
    static FixtureDiscovery list(){return FixtureDiscovery.newBuilder().setRoute(AnchorWireOracle.baseRoute()).setRevision(REVISION).setWatch(false).setMaxMembers(2).build();}
    static FixtureObservation page(){return FixtureObservation.newBuilder().setPage(FixtureDiscoveryPage.newBuilder().setRoute(AnchorWireOracle.baseRoute()).setAppliedRevision(REVISION).addMembers(member())).build();}
    static FixtureKnownAbsent absent(){return FixtureKnownAbsent.newBuilder().setRoute(AnchorWireOracle.baseRoute()).setAppliedRevision(REVISION).setWorkerId(id().getWorkerId()).build();}
    static FixtureFenced fenced(){return FixtureFenced.newBuilder().setRoute(AnchorWireOracle.baseRoute()).setAppliedRevision(REVISION).setExpectedIdentity(id()).setExpectedGeneration(GENERATION).setExpectedToken(TOKEN).build();}
    static final List<String> lines=new ArrayList<>();
    static void add(String name,String expected,WorkerContractFixture.Builder b){raw(name,expected,b.build().toByteArray());}
    static void raw(String name,String expected,byte[] raw){String actual=validate(raw);require(actual.equals(expected));lines.add(name+"\t"+expected+"\t"+HexFormat.of().formatHex(raw));}
    static WorkerContractFixture.Builder m(FixtureMembership v){return WorkerContractFixture.newBuilder().setMembership(v);}
    static WorkerContractFixture.Builder t(FixtureTelemetry v){return WorkerContractFixture.newBuilder().setTelemetry(v);}
    static WorkerContractFixture.Builder r(FixtureRenew v){return WorkerContractFixture.newBuilder().setRenew(v);}
    static WorkerContractFixture.Builder d(FixtureDiscovery v){return WorkerContractFixture.newBuilder().setDiscovery(v);}
    static WorkerContractFixture.Builder o(FixtureObservation v){return WorkerContractFixture.newBuilder().setObservation(v);}
    public static void main(String[] args)throws Exception{
       if(args.length==2&&args[0].equals("check")){
           for(String line:Files.readAllLines(Path.of(args[1]))){var x=line.split("\t",-1);require(validate(HexFormat.of().parseHex(x[2])).equals(x[1]));}
           return;
       }
       add("member","member",m(member()));
       add("no-optional-result-port","reject",m(member().toBuilder().setRegistration(registration().toBuilder().clearResultPort()).build()));
       add("no-cdc-presence","reject",m(member().toBuilder().setRegistration(registration().toBuilder().clearCdcIngestSupported()).build()));
       add("zero-generation","reject",m(member().toBuilder().setGeneration(0).build()));
       add("no-token","reject",m(member().toBuilder().clearFencingToken().build()));
       add("bad-port","reject",m(member().toBuilder().setRegistration(registration().toBuilder().setHttpPort(65536)).build()));
       add("local-shuffle","member",m(member().toBuilder().setRegistration(registration().toBuilder().setShuffle(FixtureShuffle.newBuilder().setMode("LOCAL"))).build()));
       add("remote-no-provider","reject",m(member().toBuilder().setRegistration(registration().toBuilder().setShuffle(FixtureShuffle.newBuilder().setMode("REMOTE"))).build()));
       add("stage-no-tls","reject",m(member().toBuilder().setRegistration(registration().toBuilder().setStage(FixtureStage.newBuilder().setMode("EXACT_VERSIONED").setBackendSha256("a".repeat(64)).setMaxSourceBytes(32).addAllowedMimeTypes("image/png"))).build()));
       add("stage-qualified-shape","member",m(member().toBuilder().setRegistration(registration().toBuilder().setCopyTlsPort(9012).setStage(FixtureStage.newBuilder().setMode("EXACT_VERSIONED").setBackendSha256("a".repeat(64)).setMaxSourceBytes(32).addAllowedMimeTypes("image/png"))).build()));
       add("soft-zero","soft",t(soft()));
       add("soft-present-empty-cache","soft",t(soft().toBuilder().setCacheSummary(FixtureCacheSummary.getDefaultInstance()).build()));
       add("soft-old-generation","fenced",t(soft().toBuilder().setExpectedGeneration(GENERATION-1).build()));
       add("soft-old-token","fenced",t(soft().toBuilder().setExpectedToken(TOKEN-1).build()));
       add("soft-invalid-cpu","reject",t(soft().toBuilder().setCpuUtilization(Double.NaN).build()));
       add("renew","eligible",r(renew()));
       add("renew-foreign-incarnation","fenced",r(renew().toBuilder().setExpectedIdentity(id().toBuilder().setIncarnationId("00000000-0000-0000-0000-000000000003")).build()));
       add("renew-no-op","reject",r(renew().toBuilder().clearOperationId().build()));
       add("list","discovery",d(list()));
       add("watch","discovery",d(list().toBuilder().setWatch(true).build()));
       add("watch-cursor","reject",d(list().toBuilder().setWatch(true).setContinuation(ByteString.copyFromUtf8("token")).build()));
       add("page","page",o(page()));
       add("page-other-revision","reject",o(page().toBuilder().setPage(page().getPage().toBuilder().setAppliedRevision(REVISION+1)).build()));
       add("page-duplicate-worker","reject",o(page().toBuilder().setPage(page().getPage().toBuilder().addMembers(member())).build()));
       add("unknown","unknown",o(FixtureObservation.newBuilder().setUnknown(FixtureUnknown.getDefaultInstance()).build()));
       add("absent","absent",o(FixtureObservation.newBuilder().setAbsent(absent()).build()));
       add("resync","resync",o(FixtureObservation.newBuilder().setResync(FixtureResync.getDefaultInstance()).build()));
       add("fenced","fenced",o(FixtureObservation.newBuilder().setFenced(fenced()).build()));
       add("absent-other-worker","reject",o(FixtureObservation.newBuilder().setAbsent(absent().toBuilder().setWorkerId("other")).build()));
       add("absent-no-revision","reject",o(FixtureObservation.newBuilder().setAbsent(absent().toBuilder().clearAppliedRevision()).build()));
       add("fenced-no-route","reject",o(FixtureObservation.newBuilder().setFenced(fenced().toBuilder().clearRoute()).build()));
       add("fenced-other-domain","reject",o(FixtureObservation.newBuilder().setFenced(fenced().toBuilder().setExpectedIdentity(id().toBuilder().setAdmissionDomainId("00000000-0000-0000-0000-000000000003"))).build()));
       add("fenced-other-incarnation","reject",o(FixtureObservation.newBuilder().setFenced(fenced().toBuilder().setExpectedIdentity(id().toBuilder().setIncarnationId("00000000-0000-0000-0000-000000000003"))).build()));
       add("fenced-other-generation","reject",o(FixtureObservation.newBuilder().setFenced(fenced().toBuilder().setExpectedGeneration(GENERATION-1)).build()));
       add("fenced-other-token","reject",o(FixtureObservation.newBuilder().setFenced(fenced().toBuilder().setExpectedToken(TOKEN-1)).build()));
       raw("missing","reject",new byte[0]);
       var b=m(member()).build().toByteArray();byte[] tail=Arrays.copyOf(b,b.length+3);tail[b.length]=(byte)0xf8;tail[b.length+1]=7;tail[b.length+2]=1;raw("unknown-tag","reject",tail);
       byte[] duplicate=new byte[b.length*2];System.arraycopy(b,0,duplicate,0,b.length);System.arraycopy(b,0,duplicate,b.length,b.length);raw("duplicate-oneof","reject",duplicate);
       Files.write(Path.of(args[0],"java-vectors.tsv"),lines);Files.writeString(Path.of(args[0],"inventory.txt"),inventory);
    }
}
