package org.pangrova.worker.task.admission;

import com.google.protobuf.ByteString;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;

/** An in-process, positive Worker selection. No provider credentials or unrestricted object access. */
public record ProtectedLanceOriginal(long generation, ByteString sourceScope, Map<String,Integer> fieldIds, List<String> projection,ByteString evidenceSha256,
        LanceReadObjectReceipt manifest, List<LanceReadObjectReceipt> data, Runnable requireCurrent) {
    public ProtectedLanceOriginal {
        fieldIds=Map.copyOf(fieldIds);projection=List.copyOf(projection);data=List.copyOf(data);
        if(projection.isEmpty() || projection.size()>256 || evidenceSha256.size()!=32 || generation<=0 || sourceScope.size()!=32 || sourceScope.equals(ByteString.copyFrom(new byte[32]))
                || fieldIds.isEmpty() || fieldIds.size()>256 || fieldIds.entrySet().stream().anyMatch(
                        f->f.getKey().isEmpty()||f.getValue()<0) || fieldIds.size()!=new HashSet<>(fieldIds.values()).size()
                || !manifest.hasRevision() || !manifest.getRevision().getScopeSha256().equals(sourceScope)
                || !manifest.getRelativePath().startsWith("_pangrova/prepared/") || !manifest.getRelativePath().endsWith(".manifest")
                || data.isEmpty()||data.size()>256|| data.stream().anyMatch(m->!m.hasRevision()
                        || !m.getRevision().getScopeSha256().equals(sourceScope)||!m.getRelativePath().startsWith("data/")
                        ||!m.getRelativePath().endsWith(".lance"))|| requireCurrent==null)
            throw new SecurityException("Incomplete original protected task selection");
    }
}
