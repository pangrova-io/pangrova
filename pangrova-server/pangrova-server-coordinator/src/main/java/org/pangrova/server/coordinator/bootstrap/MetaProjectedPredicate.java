package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.index.predicate.EqualTo;
import org.pangrova.connector.api.index.predicate.IndexPredicate;
import org.pangrova.connector.api.index.predicate.RangeQuery;
import org.pangrova.planner.analysis.ScanPredicates;

import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;

/** The original SELECT and the mandatory predicates in its actual single scan must agree. */
record MetaProjectedPredicate(boolean spatial, List<String> columns, List<IndexPredicate> predicates) {
    private static final String NAME="[a-z_][a-z0-9_]{0,127}";
    private static final String TABLE="("+NAME+"\\."+NAME+"\\."+NAME+")";
    private static final Pattern EQUALITY=Pattern.compile("(?i)^\\s*SELECT\\s+\\*\\s+FROM\\s+"+TABLE
            +"\\s+WHERE\\s+user_id\\s*=\\s*(-?(?:0|[1-9][0-9]{0,18}))\\s*;?\\s*$");
    // This release admits only the originally qualified 2D residual, not arbitrary spatial predicates.
    private static final Pattern RECTANGLE=Pattern.compile("(?i)^\\s*SELECT\\s+id\\s+FROM\\s+"+TABLE
            +"\\s+WHERE\\s+x\\s+BETWEEN\\s+-0\\.5\\s+AND\\s+0\\.0\\s+AND\\s+y\\s+BETWEEN\\s+0\\.0\\s+AND\\s+0\\.5\\s*;?\\s*$");

    MetaProjectedPredicate {
        columns=List.copyOf(columns);
        predicates=List.copyOf(predicates);
    }

    static Optional<MetaProjectedPredicate> select(String original, ScanPredicates scan) {
        if (original==null || original.length()>1024 || !original.chars().allMatch(c->c>0 && c<128))
            return Optional.empty();
        var eq=EQUALITY.matcher(original);
        if (eq.matches() && eq.group(1).equals(scan.table().toString()) && scan.predicates().size()==1
                && scan.predicates().get(0) instanceof EqualTo e && e.column().equals("user_id")
                && (e.value() instanceof Integer || e.value() instanceof Long)) {
            try {
                if (Long.parseLong(eq.group(2))==((Number)e.value()).longValue())
                    return Optional.of(new MetaProjectedPredicate(false,List.of("user_id"),scan.predicates()));
            } catch (NumberFormatException invalid) {
                return Optional.empty();
            }
        }
        var box=RECTANGLE.matcher(original);
        if (!box.matches() || !box.group(1).equals(scan.table().toString())
                || scan.predicates().size()<2 || scan.predicates().size()>4) return Optional.empty();
        var bounds=new HashMap<String,Double>();
        for (var item:scan.predicates()) {
            if (!(item instanceof RangeQuery range) || !(range.column().equals("x") || range.column().equals("y")))
                return Optional.empty();
            if (range.lower()!=null && (!range.lowerInclusive()
                    || !put(bounds,range.column()+".lo",range.lower()))) return Optional.empty();
            if (range.upper()!=null && (!range.upperInclusive()
                    || !put(bounds,range.column()+".hi",range.upper()))) return Optional.empty();
        }
        if (!bounds.equals(java.util.Map.of("x.lo",-0.5d,"x.hi",0d,"y.lo",0d,"y.hi",0.5d)))
            return Optional.empty();
        return Optional.of(new MetaProjectedPredicate(true,List.of("x","y"),scan.predicates()));
    }

    private static boolean put(java.util.Map<String,Double> bounds,String key,Object value) {
        if (!(value instanceof Number n) || !(n instanceof Double || n instanceof java.math.BigDecimal
                || n instanceof Float || n instanceof Integer || n instanceof Long)) return false;
        double d=n.doubleValue();
        if (!Double.isFinite(d) || (n instanceof java.math.BigDecimal decimal
                && decimal.compareTo(java.math.BigDecimal.valueOf(d))!=0)) return false;
        return bounds.putIfAbsent(key,d==0?0d:d)==null;
    }
}
