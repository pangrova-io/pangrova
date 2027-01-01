package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import java.io.*;
import java.time.Instant;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class NativeIndexAcceptanceTest {
    private static final Instant AT=Instant.parse("2026-01-01T01:02:03.123456789Z");
    @Test void independentPipeRetainsExactOriginalAndEveryReportByte() throws Exception {
        var scope=new IndexAuthorityClient.Scope("tenant","alice",2,"lake","original",3,"public","source");
        var table=UUID.fromString("9c0e7902-5d83-43d2-b33c-1cc97bbee235");
        var index=UUID.fromString("f9dbca34-71a1-48ba-8a69-f01f4bad6180");
        var def=new IndexAuthorityClient.Definition("ann",11,List.of("vec"),Map.of("algorithm","HNSW"),
                new IcebergInputReader.Snapshot(3,105,"10".repeat(32)));
        var row=new IndexAuthorityClient.Row(index,0,def,AT,AT,Optional.empty());
        var end=AT.plusSeconds(20);
        var page=new GenerationClient.Page("map-0",0,0,0,3,ByteString.copyFromUtf8("frozen-page"));
        var s=new GenerationClient.Submission("tenant","alice","job",index.toString(),"0","VECTOR_INDEX","BUILD","idempotency","12".repeat(32),
                2,2048,List.of(new GenerationClient.Access("lake","public","source","SELECT")),ByteString.copyFromUtf8("original"),
                ByteString.copyFromUtf8("dispatch"),List.of(page));
        var pub=new GenerationClient.Publication("13".repeat(32),"14".repeat(32),AT.plusSeconds(3),9);
        var p=new IndexAuthorityClient.NativeGeneration(table,row,"job",org.pangrova.common.crypto.Sha256Digests.sha256Hex(s.canonical()),7,pub);
        var report=new GenerationClient.Completion(AT,AT.plusSeconds(1),end,AT.plusSeconds(2),ByteString.copyFromUtf8("attempt"),ByteString.copyFromUtf8("Native original report"));
        var cut=new NativeIndexAcceptance.Cut(new NativeIndexAcceptance.Header(scope,table,row,Optional.of(p)),Optional.of(s),List.of(report));
        var out=new ByteArrayOutputStream();
        NativeIndexAcceptance.write(new DataOutputStream(out),cut);
        assertEquals(cut,NativeIndexAcceptance.read(new DataInputStream(new ByteArrayInputStream(out.toByteArray()))));
        byte[] truncated=Arrays.copyOf(out.toByteArray(),out.size()-1);
        assertThrows(EOFException.class,()->NativeIndexAcceptance.read(new DataInputStream(new ByteArrayInputStream(truncated))));
        var pending=new NativeIndexAcceptance.Cut(new NativeIndexAcceptance.Header(scope,table,row,Optional.empty()),Optional.empty(),List.of());
        out.reset();NativeIndexAcceptance.write(new DataOutputStream(out),pending);
        assertEquals(pending,NativeIndexAcceptance.read(new DataInputStream(new ByteArrayInputStream(out.toByteArray()))));
    }
}
