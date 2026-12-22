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

/** Validates every original member and extent before opening any Worker stream. */
final class DatasetExternalMediaBatchSelection {
    private DatasetExternalMediaBatchSelection() {}

    record Member(DatasetExternalMediaManifest.DeclaredMember original,
            DatasetExternalMediaManifest.Member retained, Instant horizon,
            List<DatasetExternalMediaWindowBatch.Request> windows) {
        Member {
            windows = List.copyOf(windows);
        }

        @Override public List<DatasetExternalMediaWindowBatch.Request> windows() { return List.copyOf(windows); }
    }

    static List<Member> resolve(DatasetExternalMediaManifest.Declaration declaration,
            List<DatasetExternalMediaWindowBatch.SelectedRequest> requests,
            IntFunction<DatasetExternalMediaManifest.Page> loadOriginalPage) {
        var windowsByMember = new LinkedHashMap<String, List<DatasetExternalMediaWindowBatch.Request>>();
        for (var selection : DatasetExternalMediaWindowBatch.validatedSelection(requests)) {
            windowsByMember.computeIfAbsent(selection.memberId(), ignored -> new ArrayList<>())
                    .add(selection.request());
        }
        var originals = declaration.members();
        var indexes = new HashMap<String, Integer>();
        for (int index = 0; index < originals.size(); index++) {
            indexes.put(originals.get(index).memberId(), index);
        }
        int width = DatasetExternalMediaManifest.MAX_PAGE_MEMBERS;
        var pages = new HashMap<Integer, DatasetExternalMediaManifest.Page>();
        var result = new ArrayList<Member>(windowsByMember.size());
        for (var selection : windowsByMember.entrySet()) {
            var index = indexes.get(selection.getKey());
            if (index == null) {
                throw new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                        "Media member is not in this Dataset version");
            }
            var page = pages.computeIfAbsent(index / width, loadOriginalPage::apply);
            var retained = page.members().get(index % width);
            DatasetExternalMediaWindowBatch.forMember(selection.getValue(), retained.offset(), retained.length());
            result.add(new Member(originals.get(index), retained, page.retainThrough(), selection.getValue()));
        }
        return List.copyOf(result);
    }
}
