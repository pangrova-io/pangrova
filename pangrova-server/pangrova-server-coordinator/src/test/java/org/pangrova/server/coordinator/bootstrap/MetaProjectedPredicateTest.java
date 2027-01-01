package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.index.predicate.EqualTo;
import org.pangrova.connector.api.index.predicate.RangeQuery;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.planner.analysis.ScanPredicates;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class MetaProjectedPredicateTest {
    static final QualifiedTableName TABLE=new QualifiedTableName("lake","db","docs");
    static final String BOX="SELECT id FROM lake.db.docs WHERE x BETWEEN -0.5 AND 0.0 AND y BETWEEN 0.0 AND 0.5";
    @Test void requiresFourInclusiveOriginalAxesAndOutput() {
        var complete=new ScanPredicates(TABLE,List.of(new RangeQuery("y",null,0.5,false,true),
            new RangeQuery("x",-0.5,null,true,false),new RangeQuery("x",null,0d,false,true),new RangeQuery("y",0d,null,true,false)));
        assertTrue(MetaProjectedPredicate.select(BOX,complete).orElseThrow().spatial());
        assertTrue(MetaProjectedPredicate.select(BOX.replace("SELECT id","SELECT x"),complete).isEmpty());
        assertTrue(MetaProjectedPredicate.select(BOX+" OR true",complete).isEmpty());
        assertTrue(MetaProjectedPredicate.select(BOX,new ScanPredicates(TABLE,complete.predicates().subList(1,4))).isEmpty());
        assertTrue(MetaProjectedPredicate.select(BOX,new ScanPredicates(TABLE,List.of(
            new RangeQuery("x",-0.5,0d,true,false),new RangeQuery("y",0d,0.5,true,true)))).isEmpty());
    }
    @Test void integerResidualNeverAuthorizesAnotherProjectionOrCount() {
        var scan=new ScanPredicates(TABLE,List.of(new EqualTo("user_id",3L)));
        String sql="SELECT * FROM lake.db.docs WHERE user_id = 3";
        assertFalse(MetaProjectedPredicate.select(sql,scan).orElseThrow().spatial());
        assertTrue(MetaProjectedPredicate.select(sql+"9",scan).isEmpty());
        assertTrue(MetaProjectedPredicate.select(sql.replace("*","COUNT(*)"),scan).isEmpty());
        assertTrue(MetaProjectedPredicate.select(sql.replace("docs","foreign"),scan).isEmpty());
    }
}
