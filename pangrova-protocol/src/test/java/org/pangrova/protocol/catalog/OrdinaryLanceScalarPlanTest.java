package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import io.substrait.proto.*;
import java.util.List;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

final class OrdinaryLanceScalarPlanTest {
    private static final String SOURCE="lake.default.quality_scores";
    private static Rel read(String name) {
        return Rel.newBuilder().setRead(ReadRel.newBuilder().setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(List.of("lake","default",name)))
                .setBaseSchema(NamedStruct.newBuilder().addNames("id").addNames("score").addNames("payload"))).build();
    }
    private static ByteString plan(Rel r) {
        return Plan.newBuilder().addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder().setInput(r))).build().toByteString();
    }
    @Test void originalFrozenWholeScalarSourceDoesNotExtendToAnotherRelationOrTableFunction() {
        assertEquals(List.of("id","score","payload"),OrdinaryLanceScalarTaskContract.requirePlan(plan(read("quality_scores")),SOURCE));
        assertThrows(IllegalArgumentException.class,()->OrdinaryLanceScalarTaskContract.requirePlan(plan(read("other")),SOURCE));
        assertThrows(IllegalArgumentException.class,()->OrdinaryLanceScalarTaskContract.requirePlan(
                plan(Rel.newBuilder().setJoin(JoinRel.newBuilder().setLeft(read("quality_scores")).setRight(read("other"))).build()),SOURCE));
        assertThrows(IllegalArgumentException.class,()->OrdinaryLanceScalarTaskContract.requirePlan(
                plan(Rel.newBuilder().setRead(ReadRel.newBuilder().setLocalFiles(ReadRel.LocalFiles.getDefaultInstance())).build()),SOURCE));
    }
    @Test void protectedModesAndEmptyUnprovenPinsCannotStandInForTheOrdinaryPositiveVersion() {
        var p=new OrdinaryLanceScalarPin(7,2,3,"12".repeat(32),"34".repeat(32),"56".repeat(32));
        assertEquals(p,OrdinaryLanceScalarPin.decode(p.bytes()));
        assertThrows(IllegalArgumentException.class,()->ProtectedLanceTaskContract.Pin.decode(p.bytes()));
        var protectedPin=new ProtectedLanceTaskContract.Pin(1,7,2,3,p.ownerSource(),p.fingerprint(),p.manifest());
        assertThrows(IllegalArgumentException.class,()->OrdinaryLanceScalarPin.decode(protectedPin.bytes()));
        assertThrows(IllegalArgumentException.class,()->new OrdinaryLanceScalarPin(7,0,1,p.ownerSource(),p.fingerprint(),p.manifest()));
    }
}
