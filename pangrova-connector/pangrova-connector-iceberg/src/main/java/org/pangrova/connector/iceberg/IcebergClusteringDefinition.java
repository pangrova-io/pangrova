package org.pangrova.connector.iceberg;

import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Type.TypeID;
import org.apache.iceberg.types.Types.NestedField;
import org.pangrova.connector.api.enums.ClusteringMode;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

/** One native field validation and declaration format for ordinary and managed clustering. */
final class IcebergClusteringDefinition {
    static final String MODE="pangrova.clustering.mode";
    static final String FIELDS="pangrova.clustering.fields";
    static final String GENERATION="pangrova.clustering.generation";
    static final String RECLUSTER_GENERATION="pangrova.recluster.generation";
    record Declaration(ClusteringMode mode,List<NestedField> fields,String generation){}

    static java.util.Optional<Declaration> read(Schema schema,Map<String,String> properties,org.apache.iceberg.SortOrder sort){
        String value=properties.get(MODE);
        if(value==null){
            if(properties.containsKey(FIELDS)||properties.containsKey(GENERATION))throw new IllegalArgumentException("Incomplete original clustering declaration");
            return java.util.Optional.empty();
        }
        var mode=ClusteringMode.valueOf(value);String ids=properties.get(FIELDS),generation=properties.get(GENERATION);
        if(ids==null||generation==null||generation.isBlank())throw new IllegalArgumentException("Incomplete original clustering declaration");
        var fields=java.util.Arrays.stream(ids.split(",")).map(Integer::parseInt).map(schema::findField).toList();
        if(fields.stream().anyMatch(f->f==null||!schema.columns().contains(f)||!f.type().isPrimitiveType()))throw new IllegalArgumentException("Original clustering field changed");
        var validated=columns(schema,fields.stream().map(NestedField::name).toList(),mode);
        if(mode==ClusteringMode.LINEAR&&(!sort.fields().stream().allMatch(f->f.transform().isIdentity()
                && f.direction()==org.apache.iceberg.SortDirection.ASC&&f.nullOrder()==org.apache.iceberg.NullOrder.NULLS_LAST)
                || !sort.fields().stream().map(f->f.sourceId()).toList().equals(validated.stream().map(NestedField::fieldId).toList())))throw new IllegalArgumentException("Original Iceberg sort declaration changed");
        return java.util.Optional.of(new Declaration(mode,validated,generation));
    }

    private static final int MAX_COLUMNS=8;
    private static final Set<TypeID> INTERLEAVE_TYPES=Set.of(TypeID.INTEGER,TypeID.LONG,TypeID.FLOAT,TypeID.DOUBLE,TypeID.STRING,TypeID.BOOLEAN);
    private IcebergClusteringDefinition() {}
    static List<NestedField> columns(Schema schema,List<String> names,ClusteringMode mode){
        Objects.requireNonNull(mode,"clustering mode");
        if(names.isEmpty()||names.size()>MAX_COLUMNS||new HashSet<>(names).size()!=names.size())throw new IllegalArgumentException("Clustering requires one to eight distinct columns");
        if(mode==ClusteringMode.INTERLEAVE&&names.size()<2)throw new IllegalArgumentException("INTERLEAVE requires at least two columns");
        return names.stream().map(name->{
            var field=schema.findField(name);
            if(field==null||!schema.columns().contains(field)||!field.type().isPrimitiveType())throw new IllegalArgumentException("Clustering column must be a top-level primitive: "+name);
            requireSupportedType(field,mode);return field;
        }).toList();
    }
    static Map<String,String> properties(List<NestedField> fields,ClusteringMode mode,UUID generation){
        if(generation.equals(new UUID(0,0)))throw new IllegalArgumentException("Missing original clustering generation");
        return Map.of(MODE,mode.name(),FIELDS,fields.stream().map(field->Integer.toString(field.fieldId())).collect(Collectors.joining(",")),GENERATION,generation.toString());
    }
    static void requireSupportedType(NestedField field,ClusteringMode mode){
        if(mode==ClusteringMode.LINEAR)Comparators.forType(field.type().asPrimitiveType());
        else if(!INTERLEAVE_TYPES.contains(field.type().typeId()))throw new IllegalArgumentException("INTERLEAVE does not support "+field.type());
    }
}
