package org.pangrova.connector.api.metadata;

import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import java.util.Optional;
import java.util.UUID;

/** Pure SDK metadata transformation. It neither enters storage nor awards a right to retain or release a snapshot. */
public interface ManagedIndexSnapshotRefs {
    record Owner(UUID tableUuid,String root,UUID index,int generation,String attempt,long snapshot) {
        public Owner {
            if(tableUuid.equals(new UUID(0,0))||index.equals(new UUID(0,0))||generation<0||snapshot<=0
                    ||attempt.isBlank()||attempt.length()>256||attempt.chars().anyMatch(Character::isISOControl))
                throw new IllegalArgumentException("Missing exact Iceberg index pin owner");
        }
    }
    record Candidate(String uri,byte[] bytes){
        public Candidate { bytes=bytes.clone(); }
        @Override public byte[] bytes(){return bytes.clone();}
    }
    /** Already in the requested state yields no new object; absence alone never authorizes historic release. */
    Optional<Candidate> prepareIndexRef(Owner owner, MetadataObject predecessor, boolean attach, UUID operation);
    /** Independently read both exact immutable versions. All non-reference table state must be unchanged. */
    void verifyIndexRef(Owner owner, MetadataObject predecessor, MetadataObject successor, boolean attach);
    boolean hasIndexRef(Owner owner,MetadataObject committed);
    /** Confirms the complete known set for one specific index only. Never returns another index's refs. */
    boolean hasExactlyIndexRefs(java.util.List<Owner> expected, MetadataObject committed);
}
