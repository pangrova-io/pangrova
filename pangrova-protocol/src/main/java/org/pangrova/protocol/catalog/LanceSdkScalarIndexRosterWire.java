package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.LanceScalarIndexCandidate.IndexMember;
import org.pangrova.protocol.catalog.LanceSdkScalarIndexRoster.Fragment;
import org.pangrova.protocol.catalog.LanceSdkScalarIndexRoster.Joined;
import org.pangrova.protocol.catalog.LanceSdkScalarIndexRoster.Segment;
import org.pangrova.protocol.v2.LanceScalarIndexKind;
import org.pangrova.protocol.v2.LanceScalarIndexPrepareRequest;
import org.pangrova.protocol.v2.LanceScalarIndexSdkFragment;
import org.pangrova.protocol.v2.LanceScalarIndexSdkSegment;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;

/** Canonical fragment and physical identity wire for the original BTree preparation and independent observation. */
@Internal
public final class LanceSdkScalarIndexRosterWire {
    private LanceSdkScalarIndexRosterWire() {}

    /** Carry only original fragments; physical IDs arrive from the SDK response. */
    public static List<LanceScalarIndexSdkFragment> encodeScope(List<Fragment> original) {
        if (original.size() < 2 || original.size() > LanceSdkScalarIndexRoster.MAX_FRAGMENTS) {
            throw new IllegalArgumentException("Invalid SDK BTree scope cardinality");
        }
        var sorted = List.copyOf(original).stream().sorted(Comparator.comparingLong(Fragment::id)).toList();
        var result = new ArrayList<LanceScalarIndexSdkFragment>(sorted.size());
        long previous = -1;
        for (var fragment : sorted) {
            if (fragment.id() <= previous) {
                throw new IllegalArgumentException("SDK BTree scope repeats an original fragment");
            }
            previous = fragment.id();
            result.add(LanceScalarIndexSdkFragment.newBuilder().setFragmentId((int) fragment.id())
                    .setVisibleRows(fragment.rows()).build());
        }
        return List.copyOf(result);
    }

    /** Decode the original signed request rather than using a current or reconstructed table roster. */
    public static List<Fragment> requireOriginalScope(LanceScalarIndexPrepareRequest request) {
        if (!request.getSecondSegmentUuid().isEmpty()
                || request.getKind() != LanceScalarIndexKind.LANCE_SCALAR_INDEX_KIND_BTREE
                || request.getSdkFragmentsCount() > request.getMaximumIndexMembers()
                || !request.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Mixed or over-budget SDK BTree request profile");
        }
        var wire = request.getSdkFragmentsList();
        var source = wire.stream()
                .map(entry -> new Fragment(Integer.toUnsignedLong(entry.getFragmentId()), entry.getVisibleRows()))
                .toList();
        if (!wire.equals(encodeScope(source))) {
            throw new IllegalArgumentException("SDK BTree fragment request is not canonical");
        }
        long rows = 0;
        for (var fragment : source) rows = Math.addExact(rows, fragment.rows());
        if (rows != request.getExpectedRows()) {
            throw new IllegalArgumentException("SDK BTree scope lost original source rows");
        }
        return source;
    }

    /** Bind all actual durable member facts to the original fragment and SDK identity exactly once. */
    public static Joined requireJoined(LanceScalarIndexPrepareRequest request,
            List<LanceScalarIndexSdkSegment> roster, List<IndexMember> members) {
        var original = requireOriginalScope(request);
        if (roster.size() != original.size() || members.isEmpty()
                || members.size() > request.getMaximumIndexMembers()) {
            throw new IllegalArgumentException("SDK BTree response differs from the original budget or roster");
        }
        var bySegment = new HashMap<String, List<IndexMember>>();
        for (var member : members) {
            var path = member.relativePath();
            int separator = path.indexOf('/', "_indices/".length());
            if (!path.startsWith("_indices/") || separator < 0) {
                throw new IllegalArgumentException("SDK BTree member has no actual segment identity");
            }
            String id = path.substring("_indices/".length(), separator);
            bySegment.computeIfAbsent(id, ignored -> new ArrayList<>()).add(member);
        }
        var actual = new ArrayList<Segment>(original.size());
        for (int index = 0; index < original.size(); index++) {
            var fragment = original.get(index);
            var returned = roster.get(index);
            if (Integer.toUnsignedLong(returned.getFragmentId()) != fragment.id()
                    || !returned.getUnknownFields().asMap().isEmpty()) {
                throw new IllegalArgumentException("SDK BTree response reordered or replaced original fragments");
            }
            UUID physical = canonicalId(returned.getPhysicalIndexUuid());
            var assigned = bySegment.remove(physical.toString());
            if (assigned == null) {
                throw new IllegalArgumentException("SDK BTree response repeats or omits a physical segment");
            }
            actual.add(new Segment(fragment, physical, assigned));
        }
        if (!bySegment.isEmpty()) {
            throw new IllegalArgumentException("SDK BTree output escaped the joined physical roster");
        }
        var grant = new LanceScalarIndexProposal.Budget(request.getSourceReadBudgetBytes(),
                request.getIndexWriteBudgetBytes(), request.getMaximumIndexMembers(), request.getMetadataBudgetBytes());
        return LanceSdkScalarIndexRoster.join(request.getProposalFingerprint(), canonicalId(request.getIndexUuid()),
                canonicalId(request.getTransactionUuid()), request.getExpectedRows(), original, actual, grant);
    }

    private static UUID canonicalId(String value) {
        var id = UUID.fromString(value);
        if (!id.toString().equals(value)) {
            throw new IllegalArgumentException("SDK BTree UUID is not canonical");
        }
        return id;
    }
}
