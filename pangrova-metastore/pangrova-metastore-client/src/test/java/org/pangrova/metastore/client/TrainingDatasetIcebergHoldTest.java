package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class TrainingDatasetIcebergHoldTest {
    private static ByteString hash(int n) {
        var v=new byte[32]; Arrays.fill(v,(byte)n); return ByteString.copyFrom(v);
    }

    static TrainingDatasetClient.Row fixture() {
        var id=UUID.fromString("03030303-0303-0303-0303-030303030303");
        var hold=new TrainingDatasetClient.IcebergHold("dataset-source-owner",id,902,"catalog-instance",7,
                hash(5),hash(6),hash(8));
        return new TrainingDatasetClient.Row(new TrainingDatasetClient.Key("team","lab","measurements","samples",1),
                "owner",Instant.ofEpochSecond(100),ByteString.copyFrom(new byte[]{1}),List.of(
                new TrainingDatasetClient.Hold("raw.lab.files",hash(2),TrainingDatasetClient.Phase.ABSENT,
                        Optional.empty(),Optional.of(hold))),ByteString.EMPTY);
    }

    @Test void ordinaryPositiveSourceRetainsItsOwnKindAndCannotMixWithGenerated() {
        var before = fixture(); var previous = before.holds().get(0);
        var genesis = new TrainingDatasetClient.OrdinaryIcebergHold("dataset-source-owner",
                UUID.fromString("03030303-0303-0303-0303-030303030303"), 902, "catalog-instance", 7, 2,
                hash(5), hash(6), hash(7), hash(8));
        var hold = new TrainingDatasetClient.Hold(previous.source(), previous.identity(), previous.phase(),
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.of(genesis));
        var after = new TrainingDatasetClient.Row(before.key(), before.principal(), before.expires(),
                before.document(), List.of(hold), before.intent(), before.control());
        var read = TrainingDatasetClient.decode(ByteString.copyFrom(after.canonical()));
        assertEquals(after, read);
        assertEquals(Optional.of(genesis), read.holds().get(0).at(TrainingDatasetClient.Phase.PINNED).ordinaryIceberg());
        assertTrue(read.holds().get(0).iceberg().isEmpty());
        assertThrows(RuntimeException.class, () -> new TrainingDatasetClient.Hold(previous.source(), previous.identity(), previous.phase(),
                Optional.empty(), previous.iceberg(), Optional.empty(), Optional.of(genesis)));
    }

    @Test void selectedSourceSurvivesCanonicalRoundTripWithoutBecomingAPaimonOwner() {
        var original=fixture();
        assertEquals(original,TrainingDatasetClient.decode(ByteString.copyFrom(original.canonical())));
        var selected=original.holds().get(0);
        assertEquals(selected.iceberg(),selected.at(TrainingDatasetClient.Phase.PINNED).iceberg());
        assertTrue(selected.paimon().isEmpty());
        var id=UUID.fromString("03030303-0303-0303-0303-030303030303");
        assertThrows(RuntimeException.class,()->new TrainingDatasetClient.Hold(selected.source(),selected.identity(),
                selected.phase(),Optional.of(new TrainingDatasetClient.PaimonHold("owner",id,1,id,hash(9))),selected.iceberg()));
        assertEquals("c35bb00219a8fea057105b6300b73aa16b20495b0fa87d006b0a98b95e1bba68",Sha256Digests.sha256Hex(original.canonical()));
    }

    @Test void releaseProofIsTaggedOnlyOnTheOriginalRetiringExport() {
        var source=fixture();
        var hold=source.holds().get(0).at(TrainingDatasetClient.Phase.PINNED);
        var base=new TrainingDatasetClient.Row(source.key(),source.principal(),source.expires(),source.document(),
                List.of(hold),ByteString.copyFromUtf8("original"));
        var old=new TrainingDatasetClient.Control(5,"job",ByteString.copyFromUtf8("retiring"),List.of(),
                List.of(),List.of(),List.of(),List.of(),Optional.empty());
        var qualified=new TrainingDatasetClient.Control(5,"job",old.records(),List.of(),List.of(),List.of(),
                List.of(),List.of(),Optional.empty(),true);
        var before=base.withControl(old);var after=base.withControl(qualified);
        assertEquals(before,TrainingDatasetClient.decode(ByteString.copyFrom(before.canonical())));
        assertEquals(after,TrainingDatasetClient.decode(ByteString.copyFrom(after.canonical())));
        assertFalse(Arrays.equals(before.canonical(),after.canonical()));
        assertThrows(RuntimeException.class,()->new TrainingDatasetClient.Control(3,"job",old.records(),List.of(),
                List.of(),List.of(),List.of(),List.of(),Optional.empty(),true));
    }

    @Test void exactProjectedTargetsAndScopedReceiptSelectorsMatchRust() {
        var r=fixture();var old=r.holds().get(0);var i=old.iceberg().orElseThrow();
        var ice=new TrainingDatasetClient.IcebergHold(i.owner(),i.table(),i.snapshot(),i.incarnation(),i.catalogRevision(),
                i.declaration(),i.catalog(),i.read(),List.of("embedding","score"));
        var h=new TrainingDatasetClient.Hold(old.source(),old.identity(),TrainingDatasetClient.Phase.PINNED,Optional.empty(),Optional.of(ice));
        var row=new TrainingDatasetClient.Row(r.key(),r.principal(),r.expires(),r.document(),List.of(h),ByteString.copyFromUtf8("original"));
        assertEquals(row,TrainingDatasetClient.decode(ByteString.copyFrom(row.canonical())));
        assertEquals("185125e0480cdd2e636fe38fdc68c1c2a341f25dd6584ccec3547fde06e68463",Sha256Digests.sha256Hex(row.canonical()));
        var obs=new TrainingDatasetClient.Observed(78,row,true,false,9,true,true,java.util.OptionalInt.empty());
        var actor=new SourceCoordinatorActor(i.read().toByteArray(),3,"co","first");
        var req=new GeneratedDatasetReader.Request(actor,obs,h,"embedding");
        assertEquals("ac6475b287c61db83b0974a12cae395dde8aba9e61508c1226670a6d7768b7f8",Sha256Digests.sha256Hex(req.select(-1).toByteArray()));
        assertEquals("84cb9e9eade649335f5b6e145d724660863971910534ba378ebb37f15862907d",Sha256Digests.sha256Hex(req.select(77).toByteArray()));
        assertThrows(IllegalArgumentException.class,()->new GeneratedDatasetReader.Request(actor,obs,h,"unprojected"));
        assertThrows(IllegalArgumentException.class,()->new GeneratedDatasetReader.Request(actor,obs,old,"embedding"));
        assertThrows(IllegalArgumentException.class,()->req.select(4096));
    }
}
