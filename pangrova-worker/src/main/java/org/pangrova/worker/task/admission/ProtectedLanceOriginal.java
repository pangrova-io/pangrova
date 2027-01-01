package org.pangrova.worker.task.admission;

import org.pangrova.protocol.catalog.ProtectedLanceTaskContract;

import java.util.HashSet;
import java.util.Map;

/** Policy-bound scalar selection with the original physical field identities. */
public record ProtectedLanceOriginal(LanceReadBinding binding, Map<String, Integer> fieldIds, Runnable requireCurrent) {
    public ProtectedLanceOriginal {
        fieldIds = Map.copyOf(fieldIds);
        if (requireCurrent == null || !binding.approval().startsWith(ProtectedLanceTaskContract.MARKER)
                || fieldIds.isEmpty() || fieldIds.size() > 256 || fieldIds.entrySet().stream()
                        .anyMatch(field -> field.getKey().isBlank() || field.getValue() < 0)
                || fieldIds.size() != new HashSet<>(fieldIds.values()).size()) {
            throw new SecurityException("Different protected Lance read role or field identity");
        }
        for (String name : binding.projection()) {
            if (!name.equals("$pangrova$stable_row_id") && !fieldIds.containsKey(name)) {
                throw new SecurityException("Protected Lance projection is outside the selected policy");
            }
        }
    }
}
