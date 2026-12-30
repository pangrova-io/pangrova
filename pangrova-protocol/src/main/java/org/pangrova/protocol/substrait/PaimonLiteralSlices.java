package org.pangrova.protocol.substrait;

import com.google.protobuf.ByteString;
import io.substrait.proto.Rel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.PaimonAppendWinner;

import java.util.ArrayList;
import java.util.List;

/** Lossless bounded slicing of a closed literal append. No reader, join, distinct or limit can use this route. */
@Internal
public final class PaimonLiteralSlices {
    // Small INSERTs retain their existing single task. Bound one cohort by the available real Worker count.
    private static final int MIN_ROWS_PER_WRITER = 64;
    private PaimonLiteralSlices() {}

    public static List<ByteString> split(ByteString original, List<String> columns, int workers) {
        if (workers < 2 || original.isEmpty() || original.size() > 65536) return List.of();
        var rows = InsertLiteralRows.decode(original, columns);
        int n = Math.min(Math.min(PaimonAppendWinner.MAX_ELECTED, workers), rows.size() / MIN_ROWS_PER_WRITER);
        if (n < 2) return List.of();
        try {
            var plan = SubstraitPlanCodec.parse(original);
            var rel = plan.getRelations(0);
            var root = rel.getRoot();
            var input = root.getInput();
            if (size(input) != rows.size()) throw incomplete();
            var parts = new ArrayList<ByteString>(n);
            for (int i = 0; i < n; i++) {
                int start = (int)((long)i*rows.size()/n);
                int end = (int)((long)(i+1)*rows.size()/n);
                var piece = slice(input,start,end);
                var wire = plan.toBuilder().setRelations(0, rel.toBuilder().setRoot(root.toBuilder().setInput(piece))).build().toByteString();
                if (wire.size()>65536 || !InsertLiteralRows.decode(wire,columns).equals(rows.subList(start,end))) throw incomplete();
                parts.add(wire);
            }
            return List.copyOf(parts);
        } catch (com.google.protobuf.InvalidProtocolBufferException e) { throw new IllegalArgumentException("Invalid original Paimon literal plan",e); }
    }

    /** Only called after the whole tree passed the bounded closed-literal proof. */
    private static int size(Rel r) {
        if (r.hasRead()) return r.getRead().getVirtualTable().getExpressionsCount();
        if (r.hasProject()) return size(r.getProject().getInput());
        if (r.hasSet()) {
            int n=0;
            for (var branch:r.getSet().getInputsList()) n=Math.addExact(n,size(branch));
            return n;
        }
        throw incomplete();
    }

    private static Rel slice(Rel r,int from,int to) {
        int total=size(r);
        if(from<0 || from>=to || to>total)throw incomplete();
        if(from==0 && to==total)return r;
        if(r.hasRead()){
            var read=r.getRead();
            var table=read.getVirtualTable();
            return r.toBuilder().setRead(read.toBuilder().setVirtualTable(table.toBuilder().clearExpressions()
                    .addAllExpressions(table.getExpressionsList().subList(from,to)))).build();
        }
        if(r.hasProject()){
            var projection=r.getProject();
            return r.toBuilder().setProject(projection.toBuilder().setInput(slice(projection.getInput(),from,to))).build();
        }
        var result=new ArrayList<Rel>();
        int offset=0;
        for(var branch:r.getSet().getInputsList()){
            int end=Math.addExact(offset,size(branch));
            if(from<end && to>offset)result.add(slice(branch,Math.max(from,offset)-offset,Math.min(to,end)-offset));
            offset=end;
            if(offset>=to)break;
        }
        if(result.isEmpty())throw incomplete();
        return result.size()==1 ? result.get(0) : r.toBuilder().setSet(r.getSet().toBuilder().clearInputs().addAllInputs(result)).build();
    }

    private static IllegalArgumentException incomplete(){return new IllegalArgumentException("Original Paimon literal partition did not reconcile");}
}
