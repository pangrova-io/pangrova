package org.pangrova.server.coordinator.bootstrap;

import java.util.regex.Pattern;

/** Planning prefilter for the independent original SQL text reader. Meta verifies the statement,
 * current column authority and actual source again. This does not authorize a storage read. */
final class MetaNativeTextQuery {
    private MetaNativeTextQuery(){}
    private static final String ID="[A-Za-z_][A-Za-z_0-9]{0,127}", TERM="[A-Za-z0-9_]{1,128}";
    private static final String NUM="[+\\-]?(?:[0-9]{1,24}(?:\\.[0-9]{0,24})?|\\.[0-9]{1,24})(?:[eE][+\\-]?[0-9]{1,3})?";
    static boolean accepts(String sql,String fqn,String column){
        if(sql==null||sql.length()>16384||!column.matches(ID)||!fqn.matches(ID+"\\."+ID+"\\."+ID))return false;
        var col=Pattern.quote(column);
        var select="(?i)\\A\\s*SELECT\\s+"+ID+"\\s*,\\s*";
        var from="\\s+AS\\s+"+ID+"\\s+FROM\\s+"+Pattern.quote(fqn)+"\\s+WHERE\\s+MATCH\\s*\\(\\s*"+col+"\\s*,\\s*'(?<term>"+TERM+")'\\s*\\)\\s+ORDER\\s+BY\\s+";
        var end="\\s+LIMIT\\s+(?<k>[1-9][0-9]{0,3})\\s*\\z";
        var score="BM25_SCORE\\s*\\(\\s*"+col+"\\s*,\\s*'(%s)'\\s*\\)";
        var bm=Pattern.compile(select+score.formatted("?<s>"+TERM)+from+score.formatted("?<o>"+TERM)+"\\s+DESC"+end).matcher(sql);
        if(bm.matches()) return bm.group("s").equals(bm.group("term"))&&bm.group("o").equals(bm.group("term"))&&Integer.parseInt(bm.group("k"))<=4096;
        var vector="L2_DISTANCE\\s*\\(\\s*(?<v>"+ID+")\\s*,\\s*ARRAY\\s*\\[(?<nums>[0-9+eE.,\\-\\s]{1,14000})\\]\\s*\\)";
        var h=Pattern.compile(select+"(?<exp>"+vector+")"+from+"\\k<exp>(?:\\s+ASC)?"+end).matcher(sql);
        if(!h.matches()||h.group("v").equalsIgnoreCase(column)||Integer.parseInt(h.group("k"))>4096)return false;
        var values=h.group("nums").split(",",-1);if(values.length>2048)return false;
        try {for(var n:values){var v=n.trim();if(v.length()>32||!v.matches(NUM)||!Float.isFinite(Float.parseFloat(v)))return false;}}
        catch(NumberFormatException invalid){return false;}return true;
    }
}
