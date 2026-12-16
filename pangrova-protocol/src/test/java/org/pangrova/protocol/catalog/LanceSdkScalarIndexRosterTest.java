package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.catalog.LanceScalarIndexCandidate.IndexMember;
import org.pangrova.protocol.catalog.LanceSdkScalarIndexRoster.Fragment;
import org.pangrova.protocol.catalog.LanceSdkScalarIndexRoster.Segment;
import org.pangrova.protocol.v2.LanceScalarIndexKind;
import org.pangrova.protocol.v2.LanceScalarIndexPrepareRequest;
import org.pangrova.protocol.v2.LanceScalarIndexPrepareResult;
import org.pangrova.protocol.v2.LanceScalarIndexSdkSegment;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceSdkScalarIndexRosterTest {
    private static final String HASH = "a".repeat(64);
    private static final UUID LOGICAL = new UUID(0, 10);
    private static final UUID TX = new UUID(0, 11);
    private static final Fragment A = new Fragment(2, 7);
    private static final Fragment B = new Fragment(4, 9);
    private static final Fragment C = new Fragment(8, 11);
    private static final UUID FIRST = new UUID(0, 12);
    private static final UUID SECOND = new UUID(0, 13);
    private static final UUID THIRD = new UUID(0, 14);
    private static final List<Fragment> ORIGINAL = List.of(A, B, C);

    @Test
    void residualCoverageMatchesTheIndependentNativeFrame() {
        var uncovered = org.pangrova.protocol.v2.LanceScalarIndexSdkFragment.newBuilder()
                .setFragmentId(8).setVisibleRows(5);
        var request = LanceScalarIndexPrepareRequest.newBuilder()
                .setKind(LanceScalarIndexKind.LANCE_SCALAR_INDEX_KIND_BTREE)
                .setMaximumIndexMembers(5).setExpectedRows(13)
                .addAllSdkFragments(LanceSdkScalarIndexRosterWire.encodeScope(
                        List.of(new Fragment(2, 3), new Fragment(4, 5))))
                .setSdkResidualFragment(uncovered).build();
        var manifest = java.util.HexFormat.of().parseHex("ab".repeat(32));
        assertThat(java.util.HexFormat.of().formatHex(LanceSdkScalarIndexRosterWire.residualCoverageSha256(
                request, manifest, List.of(SECOND, FIRST))))
                .isEqualTo("e0586ab9ee9ed9fbf75be2d5eac1861995132efd97bc9606f26e24b6641d8a58");
        assertThatThrownBy(() -> LanceSdkScalarIndexRosterWire.requireOriginalScope(
                request.toBuilder().setSdkResidualFragment(uncovered.setFragmentId(2)).build()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void joinsThreeSdkIdsIndependentlyOfArrivalOrder() {
        var a = segment(A, FIRST);
        var b = segment(B, SECOND);
        var c = segment(C, THIRD);
        var joined = join(List.of(c, a, b), 30, 3);
        assertThat(joined.sha256()).isEqualTo(join(List.of(a, b, c), 30, 3).sha256());
        assertThat(joined.segments()).containsExactly(a, b, c);
        assertThat(joined.indexMembers()).hasSize(3);
        assertThat(joined.rows()).isEqualTo(27);
        assertThat(joined.bytes()).isEqualTo(30);
        assertThat(joined.sha256()).isEqualTo("b762303368419d431ba187d6cbdf3e85b3297b3642f7b729a81a49e286cf8b45")
                .isNotEqualTo(join(List.of(segment(A, SECOND), segment(B, FIRST), c), 30, 3).sha256());
    }

    @Test
    void rejectsMissingForeignDuplicateBorrowedAndOverBudgetSegments() {
        var a = segment(A, FIRST);
        var b = segment(B, SECOND);
        var c = segment(C, THIRD);
        for (var invalid : List.of(List.of(a, b), List.of(a, b, segment(C, FIRST)),
                List.of(a, b, segment(new Fragment(9, C.rows()), THIRD)),
                List.of(a, b, segment(new Fragment(C.id(), 12), THIRD)),
                List.of(a, b, segment(C, LOGICAL)), List.of(a, b, segment(C, TX)))) {
            assertThatThrownBy(() -> join(invalid, 30, 3)).isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> join(List.of(a, b, c), 29, 3)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> join(List.of(a, b, c), 30, 2)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Segment(A, FIRST, b.members())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void deployedWireRoundTripsOriginalScopeAndActualPhysicalIds() throws Exception {
        var request = LanceScalarIndexPrepareRequest.newBuilder().setProposalFingerprint(HASH)
                .setKind(LanceScalarIndexKind.LANCE_SCALAR_INDEX_KIND_BTREE).setIndexUuid(LOGICAL.toString())
                .setTransactionUuid(TX.toString()).setExpectedRows(27).setSourceReadBudgetBytes(128)
                .setIndexWriteBudgetBytes(30).setMaximumIndexMembers(3).setMetadataBudgetBytes(64)
                .addAllSdkFragments(LanceSdkScalarIndexRosterWire.encodeScope(List.of(C, A, B))).build();
        var a = segment(A, FIRST);
        var b = segment(B, SECOND);
        var c = segment(C, THIRD);
        var expected = join(List.of(c, b, a), 30, 3);
        var roster = expected.segments().stream().map(segment -> LanceScalarIndexSdkSegment.newBuilder()
                .setFragmentId((int) segment.fragment().id()).setPhysicalIndexUuid(segment.sdkId().toString())
                .build()).toList();
        var prepared = LanceScalarIndexPrepareResult.newBuilder().addAllSdkSegments(roster).build();
        var reopened = LanceScalarIndexPrepareResult.parseFrom(prepared.toByteArray());
        assertThat(LanceSdkScalarIndexRosterWire.requireJoined(
                LanceScalarIndexPrepareRequest.parseFrom(request.toByteArray()), reopened.getSdkSegmentsList(),
                expected.indexMembers()).sha256()).isEqualTo(expected.sha256());
        assertThatThrownBy(() -> LanceSdkScalarIndexRosterWire.requireJoined(
                request.toBuilder().setSecondSegmentUuid(SECOND.toString()).build(), roster,
                expected.indexMembers())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceSdkScalarIndexRosterWire.requireJoined(
                request, List.of(roster.get(1), roster.get(0), roster.get(2)), expected.indexMembers()))
                .isInstanceOf(IllegalArgumentException.class);
        var foreign = segment(C, new UUID(0, 99)).members().get(0);
        assertThatThrownBy(() -> LanceSdkScalarIndexRosterWire.requireJoined(
                request, roster, List.of(a.members().get(0), b.members().get(0), foreign)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static Segment segment(Fragment fragment, UUID id) {
        return new Segment(fragment, id, List.of(new IndexMember("_indices/" + id + "/index.lance", 10, HASH)));
    }

    private static LanceSdkScalarIndexRoster.Joined join(List<Segment> actual, long bytes, int members) {
        return LanceSdkScalarIndexRoster.join(HASH, LOGICAL, TX, 27, ORIGINAL, actual,
                new LanceScalarIndexProposal.Budget(128, bytes, members, 64));
    }
}
