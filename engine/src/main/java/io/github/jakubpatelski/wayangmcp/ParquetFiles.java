/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericFixed;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.avro.AvroParquetReader;
import org.apache.parquet.avro.AvroReadSupport;
import org.apache.parquet.avro.AvroSchemaConverter;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.DateLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.DecimalLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.EnumLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.IntLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.StringLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.operators.MapOperator;
import org.apache.wayang.basic.operators.ParquetSource;
import org.apache.wayang.core.optimizer.cardinality.FixedSizeCardinalityEstimator;
import org.apache.wayang.core.plan.wayangplan.Operator;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Consumer;

/** Parquet files. In its own class, because the desktop extension does not contain the Parquet libraries. */
final class ParquetFiles {

    private ParquetFiles() {
    }

    static Map<String, Sources.Format> schema(Catalog.Dataset d) {
        MessageType schema = ParquetSource.create(d.url, new String[0]).getSchema();
        Map<String, Sources.Format> columns = new LinkedHashMap<>();
        for (Type field : schema.getFields()) {
            // Wayang reads the schema of the whole file, so one such column breaks queries on all the others.
            LogicalTypeAnnotation type = field.getLogicalTypeAnnotation();
            if (type instanceof TimeLogicalTypeAnnotation || type instanceof TimestampLogicalTypeAnnotation
                    && ((TimestampLogicalTypeAnnotation) type).getUnit() == TimeUnit.NANOS) {
                throw new IllegalStateException(d.name + ": column '" + field.getName() + "' has a type that Wayang "
                        + "cannot read. Save times as text, and timestamps in microseconds");
            }
            // Spark would read these names as values and not as columns.
            if (field.getName().toLowerCase().matches("true|false|null")) {
                throw new IllegalStateException(d.name + ": rename column '" + field.getName() + "'");
            }
            columns.put(field.getName(), format(field));
        }
        try {
            new AvroSchemaConverter().convert(schema); // what Wayang does for Java Streams
        } catch (RuntimeException e) {
            throw new IllegalStateException(d.name + ": Wayang cannot read this file. Column names may only have "
                    + "letters, digits and _, and old INT96 timestamps are not supported", e);
        }
        return columns;
    }

    private static Sources.Format format(Type field) {
        Sources.Format f = new Sources.Format();
        LogicalTypeAnnotation type = field.getLogicalTypeAnnotation();
        if (!field.isPrimitive() || field.isRepetition(Type.Repetition.REPEATED)) {
            f.supported = false;
        } else if (type instanceof DecimalLogicalTypeAnnotation) {
            f.number = true;
            f.scale = ((DecimalLogicalTypeAnnotation) type).getScale();
        } else if (type instanceof DateLogicalTypeAnnotation) {
            f.since1970 = ChronoUnit.DAYS;
        } else if (type instanceof TimestampLogicalTypeAnnotation) {
            TimestampLogicalTypeAnnotation t = (TimestampLogicalTypeAnnotation) type;
            f.since1970 = t.getUnit() == TimeUnit.MILLIS ? ChronoUnit.MILLIS : ChronoUnit.MICROS;
            f.utc = t.isAdjustedToUTC();
        } else if (type instanceof IntLogicalTypeAnnotation && !((IntLogicalTypeAnnotation) type).isSigned()
                && ((IntLogicalTypeAnnotation) type).getBitWidth() >= 32) {
            f.supported = false; // Java Streams would show large unsigned numbers as negative
        } else if (type == null || type instanceof IntLogicalTypeAnnotation) {
            switch (field.asPrimitiveType().getPrimitiveTypeName()) {
                case INT32: case INT64: case FLOAT: case DOUBLE: f.number = true; break;
                case BOOLEAN: break;
                default: f.supported = false; // bytes without a meaning
            }
        } else {
            f.supported = type instanceof StringLogicalTypeAnnotation || type instanceof EnumLogicalTypeAnnotation;
        }
        return f;
    }

    static void forEach(Catalog.Dataset d, Catalog.Column c, Consumer<Object> use) throws IOException {
        Configuration conf = new Configuration();
        Schema all = new AvroSchemaConverter().convert(ParquetSource.create(d.url, new String[0]).getSchema());
        Schema.Field field = all.getField(c.name);
        Schema one = Schema.createRecord(all.getName(), null, all.getNamespace(), false,
                java.util.List.of(new Schema.Field(field.name(), field.schema(), null, (Object) null)));
        AvroReadSupport.setAvroReadSchema(conf, one);
        AvroReadSupport.setRequestedProjection(conf, one);
        try (ParquetReader<GenericRecord> reader = AvroParquetReader
                .<GenericRecord>builder(HadoopInputFile.fromPath(new Path(d.url), conf))
                .withDataModel(new GenericData()).build()) {
            for (GenericRecord r; (r = reader.read()) != null; ) use.accept(decimal(r.get(0), c.format));
        }
    }

    /** Wayang's own reader; Parquet stores each column apart, so the other columns are not read. */
    static Operator read(Catalog.Dataset d, String[] names) {
        // An empty list would mean every column, so a plain row count reads one: if possible, one that is not hidden.
        String[] columns = names.length > 0 ? names : new String[]{d.columns.values().stream()
                .filter(c -> c.access != Catalog.Access.HIDDEN).map(c -> c.name).findFirst().orElse(d.fields.get(0))};
        Sources.Format[] formats = new Sources.Format[names.length];
        for (int i = 0; i < names.length; i++) formats[i] = d.columns.get(names[i]).format;

        ParquetSource source = ParquetSource.create(d.url, columns);
        // Wayang's own row count fails for a path with a space or a letter such as å, so give it the exact number.
        long rows = source.getMetadata().getBlocks().stream().mapToLong(b -> b.getRowCount()).sum();
        source.setCardinalityEstimator(0, new FixedSizeCardinalityEstimator(rows));
        MapOperator<Record, Record> decimals = new MapOperator<>(r -> {
            Object[] v = new Object[formats.length];
            for (int i = 0; i < v.length; i++) v[i] = decimal(r.getField(i), formats[i]);
            return new Record(v);
        }, Record.class, Record.class);
        source.connectTo(0, decimals, 0);
        return decimals;
    }

    /** On Java Streams, Wayang returns decimals as bytes that hold a whole number (12.50 is 1250 with scale 2). */
    private static Object decimal(Object v, Sources.Format f) {
        byte[] bytes;
        if (v instanceof GenericFixed) bytes = ((GenericFixed) v).bytes();
        else if (v instanceof ByteBuffer) {
            bytes = new byte[((ByteBuffer) v).remaining()];
            ((ByteBuffer) v).duplicate().get(bytes);
        } else return v;
        return new BigDecimal(new BigInteger(bytes), f.scale);
    }
}
