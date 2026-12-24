package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.function.IntFunction;
import java.util.function.Function;

/** Validates every original member and extent before opening any Worker stream. */
final class DatasetExternalMediaBatchSelection {
    private DatasetExternalMediaBatchSelection() {}

    record Member(DatasetExternalMediaManifest.DeclaredMember original,
            DatasetExternalMediaManifest.Member retained, Instant horizon,
            List<DatasetExternalMediaWindowBatch.Request> windows, boolean managed) {
        Member {
            windows = List.copyOf(windows);
        }

        @Override public List<DatasetExternalMediaWindowBatch.Request> windows() { return List.copyOf(windows); }
    }

    static List<Member> resolve(DatasetExternalMediaManifest.Declaration declaration,
            List<DatasetExternalMediaWindowBatch.SelectedRequest> requests,
            IntFunction<DatasetExternalMediaManifest.Page> loadOriginalPage) {
        var originals = declaration.members();
        var indexes = new HashMap<String, Integer>();
        for (int index = 0; index < originals.size(); index++) {
            indexes.put(originals.get(index).memberId(), index);
        }
        int width = DatasetExternalMediaManifest.MAX_PAGE_MEMBERS;
        var pages = new HashMap<Integer, DatasetExternalMediaManifest.Page>();
        return resolveLocated(requests, memberId -> {
            var index = indexes.get(memberId);
            if (index == null) throw unknownMember();
            var page = pages.computeIfAbsent(index / width, loadOriginalPage::apply);
            return new Located(originals.get(index), page.members().get(index % width), page.retainThrough(),
                    declaration.managedPublications().containsKey(memberId));
        });
    }

    record Located(DatasetExternalMediaManifest.DeclaredMember original,
            DatasetExternalMediaManifest.Member retained, Instant horizon, boolean managed) {}

    static List<Member> resolveLocated(List<DatasetExternalMediaWindowBatch.SelectedRequest> requests,
            Function<String, Located> locate) {
        var windowsByMember = new LinkedHashMap<String, List<DatasetExternalMediaWindowBatch.Request>>();
        for (var selection : DatasetExternalMediaWindowBatch.validatedSelection(requests)) {
            windowsByMember.computeIfAbsent(selection.memberId(), ignored -> new ArrayList<>())
                    .add(selection.request());
        }
        var result = new ArrayList<Member>(windowsByMember.size());
        for (var selection : windowsByMember.entrySet()) {
            var located = locate.apply(selection.getKey());
            if (!located.original().memberId().equals(selection.getKey())
                    || !located.retained().memberId().equals(selection.getKey())) {
                throw unknownMember();
            }
            var retained = located.retained();
            DatasetExternalMediaWindowBatch.forMember(selection.getValue(), retained.offset(), retained.length());
            result.add(new Member(located.original(), retained, located.horizon(), selection.getValue(),
                    located.managed()));
        }
        return List.copyOf(result);
    }
    private static PangrovaException unknownMember() {
        return new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                "Media member is not in this Dataset version");
    }
}
