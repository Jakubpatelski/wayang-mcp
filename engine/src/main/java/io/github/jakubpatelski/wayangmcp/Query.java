/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.jakubpatelski.wayangmcp.Catalog.Access;
import io.github.jakubpatelski.wayangmcp.Catalog.Column;
import io.github.jakubpatelski.wayangmcp.Catalog.Dataset;
import io.github.jakubpatelski.wayangmcp.Catalog.Type;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * A validated aggregate query. The model sends data (names, operators, values), never code, and every name is
 * checked against the {@link Catalog} here, before a Wayang plan exists.
 */
public class Query {

    /** Where a needed value sits: in the main dataset or in one of the joined ones. */
    static class Ref implements Serializable {
        final String label;
        /** 0 is the main dataset, 1 the first joined one, and so on. */
        final int source;
        final int index;
        final boolean number;
        /** Only for group-by columns such as "date:year"; otherwise null. */
        Bucket bucket;
        /** The administrator's bounds, only for columns that are aggregated; null if not set. */
        Double lower;
        Double upper;

        Ref(String label, int source, int index, boolean number) {
            this.label = label;
            this.source = source;
            this.index = index;
            this.number = number;
        }
    }

    /** One lookup dataset and the two columns that must be equal. */
    static class Join {
        Dataset dataset;
        /** In the main dataset or in a dataset joined earlier. Compared as text, like the right key. */
        Ref left;
        int rightKey;
    }

    static class Filter implements Serializable {
        Ref ref;
        String op;
        final ArrayList<Object> values = new ArrayList<>();
        /** For 'contains', prepared once. Doing this for every row let a long text make a query very slow. */
        String lowerCase;

        boolean test(Object actual) {
            Work.FILTER_TESTS.increment();
            if (actual == null) return false;
            switch (op) {
                case "in": return values.contains(actual);
                case "eq": return actual.equals(values.get(0));
                case "ne": return !actual.equals(values.get(0));
                case "contains": return lower(actual.toString()).contains(this.lowerCase);
                default:
            }
            @SuppressWarnings("unchecked")
            int c = ((Comparable<Object>) actual).compareTo(values.get(0));
            switch (op) {
                case "lt": return c < 0;
                case "le": return c <= 0;
                case "gt": return c > 0;
                default: return c >= 0;
            }
        }
    }

    /** Letter by letter. String.toLowerCase is very slow for a long text with many Greek capital sigmas. */
    private static String lower(String s) {
        StringBuilder b = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) b.append(Character.toLowerCase(s.charAt(i)));
        return b.toString();
    }

    static class Aggregate implements Serializable {
        String fn;
        /** Null for count(*). */
        Ref ref;
        String label;
    }

    private static final int MAX_JOINS = 3;
    /** Generous for real questions, and small enough that no question can keep the server busy for long. */
    private static final int MAX_TEXT = 200;
    private static final int MAX_LIST = 200;
    private static final int MAX_FILTERS = 20;
    private static final int MAX_GROUP_BY = 10;
    private static final int MAX_AGGREGATES = 20;
    private static final Set<String> OPS = Set.of("eq", "ne", "lt", "le", "gt", "ge", "in", "contains");
    private static final Set<String> FNS = Set.of("count", "sum", "avg", "min", "max");

    final Dataset main;
    final ArrayList<Join> joins = new ArrayList<>();
    final ArrayList<Filter> filters = new ArrayList<>();
    final ArrayList<Ref> groupBy = new ArrayList<>();
    final ArrayList<Aggregate> aggregates = new ArrayList<>();
    String orderBy;
    boolean descending;
    int limit;
    boolean trend;

    Query(Catalog catalog, JsonNode json) {
        atMost(MAX_FILTERS, json.path("filters"), "filters");
        atMost(MAX_GROUP_BY, json.path("group_by"), "group_by columns");
        atMost(MAX_AGGREGATES, json.path("aggregates"), "aggregates");
        this.main = dataset(catalog, json.path("dataset").asText());

        // "join" is the older way to write a list with one lookup dataset.
        JsonNode many = json.path("joins");
        if (json.path("join").isObject()) {
            if (many.size() > 0) throw new UserError("Use either 'join' or 'joins', not both.");
            addJoin(catalog, json.get("join"));
        }
        if (many.size() > MAX_JOINS) throw new UserError("At most " + MAX_JOINS + " joins are allowed.");
        for (JsonNode join : many) {
            String name = join.path("dataset").asText();
            // Columns are written 'dataset.column', so a dataset used twice would be ambiguous.
            if (name.equals(this.main.name) || this.joins.stream().anyMatch(j -> j.dataset.name.equals(name))) {
                throw new UserError("Each dataset can be used only once in 'joins'.");
            }
            addJoin(catalog, join);
        }

        for (JsonNode f : json.path("filters")) {
            Filter filter = new Filter();
            filter.ref = publicRef(f.path("column").asText(), "filter on");
            filter.op = f.path("op").asText();
            if (!OPS.contains(filter.op)) throw new UserError("Unknown filter op. Use one of " + sorted(OPS) + ".");
            JsonNode value = f.path("value");
            if (value.isArray() != filter.op.equals("in")) throw new UserError("Only 'in' takes a list, and it needs one.");
            atMost(MAX_LIST, value, "values in a list");
            if (value.isArray()) value.forEach(v -> filter.values.add(literal(filter.ref, v)));
            else filter.values.add(literal(filter.ref, value));
            if (filter.op.equals("contains")) filter.lowerCase = lower(filter.values.get(0).toString());
            this.filters.add(filter);
        }

        for (JsonNode g : json.path("group_by")) this.groupBy.add(groupRef(catalog, g.asText()));

        for (JsonNode a : json.path("aggregates")) {
            Aggregate agg = new Aggregate();
            agg.fn = a.path("fn").asText();
            if (!FNS.contains(agg.fn)) throw new UserError("Unknown aggregate. Use one of " + sorted(FNS) + ".");
            if (a.hasNonNull("column")) {
                agg.ref = aggregateRef(a.get("column").asText(), agg.fn);
                if (!agg.fn.equals("count") && !agg.ref.number) {
                    throw new UserError("'" + agg.fn + "' needs a number column.");
                }
            } else if (!agg.fn.equals("count")) {
                throw new UserError("'" + agg.fn + "' needs a column.");
            }
            agg.label = agg.ref == null ? "count" : agg.fn + "_" + agg.ref.label;
            this.aggregates.add(agg);
        }
        if (this.aggregates.isEmpty()) throw new UserError("Ask for at least one aggregate; raw rows are not available.");

        List<String> labels = labels();
        if (new HashSet<>(labels).size() != labels.size()) throw new UserError("The same output column appears twice.");
        if (json.hasNonNull("order_by")) {
            this.orderBy = json.get("order_by").asText();
            if (!labels.contains(this.orderBy)) throw new UserError("order_by must be one of " + labels + ".");
        }
        this.descending = json.path("descending").asBoolean(true);
        int asked = json.path("limit").asInt(catalog.maxRows);
        if (asked < 1) throw new UserError("limit must be at least 1.");
        this.limit = Math.min(asked, catalog.maxRows);
        this.trend = json.path("trend").asBoolean(false);
        if (this.trend) {
            if (this.groupBy.stream().filter(r -> r.bucket != null).count() != 1) {
                throw new UserError("A trend needs exactly one bucketed column in group_by, such as 'date:year' or 'age:10'.");
            }
        }
    }

    /** The left column may belong to any dataset joined so far, which allows chains as well as stars. */
    private void addJoin(Catalog catalog, JsonNode json) {
        Join join = new Join();
        join.dataset = dataset(catalog, json.path("dataset").asText());
        String leftName = json.path("left_column").asText();
        int source = source(leftName);
        Column left = column(source, leftName);
        Column right = visible(join.dataset, json.path("right_column").asText());
        for (Column c : new Column[]{left, right}) {
            if (c.access == Access.AGGREGATE) throw new UserError("Column '" + c.name + "' cannot be a join key.");
        }
        // A repeated key would multiply rows, and so make small groups look large. In noise mode, whether people repeat is
        // private, so it must not show in an error; there the limits per person make a repeated key harmless.
        if (!right.unique && join.dataset.protection == null) {
            throw new UserError("Join onto a lookup dataset: '" + join.dataset.name + "." + right.name + "' is not unique.");
        }
        join.left = new Ref(leftName, source, left.index, false);
        join.rightKey = right.index;
        this.joins.add(join);
    }

    /** Dataset number 0 is the main one, the others are in the order in which they are joined. */
    Dataset source(int number) {
        return number == 0 ? this.main : this.joins.get(number - 1).dataset;
    }

    void requireSameColumns() {
        for (int i = 0; i <= this.joins.size(); i++) Sources.requireSameColumns(source(i));
    }

    List<String> labels() {
        List<String> labels = new ArrayList<>();
        this.groupBy.forEach(r -> labels.add(r.label));
        this.aggregates.forEach(a -> labels.add(a.label));
        return labels;
    }

    private static List<String> sorted(Set<String> s) {
        List<String> l = new ArrayList<>(s);
        l.sort(null);
        return l;
    }

    static Dataset dataset(Catalog catalog, String name) {
        Dataset d = catalog.datasets.get(name);
        if (d == null) throw new UserError("Unknown dataset. Available: " + catalog.datasets.keySet() + ".");
        return d;
    }

    /** Hidden columns get the same answer as columns that do not exist. */
    private static Column visible(Dataset d, String name) {
        Column c = d.columns.get(name);
        if (c == null || c.access == Access.HIDDEN) throw new UserError("No column '" + name + "' in '" + d.name + "'.");
        return c;
    }

    /** Which dataset a name such as 'departments.name' belongs to; names without a joined dataset are in the main one. */
    private int source(String name) {
        for (int i = 1; i <= this.joins.size(); i++) if (name.startsWith(source(i).name + ".")) return i;
        return 0;
    }

    private Column column(int source, String name) {
        return visible(source(source), source == 0 ? name : name.substring(source(source).name.length() + 1));
    }

    private Ref publicRef(String name, String use) {
        int source = source(name);
        Column c = column(source, name);
        if (c.access != Access.PUBLIC) {
            throw new UserError("Policy: cannot " + use + " '" + name + "' (" + c.access.name().toLowerCase() + " only).");
        }
        return new Ref(name, source, c.index, c.type == Type.NUMBER);
    }

    /** A plain column, or one with a bucket size such as 'date:year'. Both need the same access. */
    private Ref groupRef(Catalog catalog, String name) {
        int colon = name.lastIndexOf(':');
        Bucket bucket = colon < 0 ? null : Bucket.parse(name.substring(colon + 1));
        if (bucket == null) return publicRef(name, "group by");
        catalog.privacy.refuseInNoiseMode("grouping into buckets");
        Ref plain = publicRef(name.substring(0, colon), "group by");
        if (plain.number != bucket.forNumbers()) {
            throw new UserError(plain.number
                    ? "'" + plain.label + "' is a number column: use a width, such as '" + plain.label + ":10'."
                    : "'" + plain.label + "' is a text column: use ':year', ':quarter' or ':month' if it holds dates.");
        }
        Ref ref = new Ref(name, plain.source, plain.index, plain.number);
        ref.bucket = bucket;
        return ref;
    }

    private Ref aggregateRef(String name, String fn) {
        int source = source(name);
        Column c = column(source, name);
        if (c.access == Access.KEY) throw new UserError("Policy: '" + name + "' can only be used to join.");
        if (c.access == Access.AGGREGATE) {
            // min and max return one subject's exact value.
            if (fn.equals("min") || fn.equals("max")) {
                throw new UserError("Policy: '" + fn + "' would reveal a single value of '" + name + "'. Use avg, sum or count.");
            }
            // One lookup row repeats for every match, so a large group could still expose a single value.
            if (source > 0) throw new UserError("Policy: '" + name + "' cannot be aggregated through a join.");
        }
        Ref ref = new Ref(name, source, c.index, c.type == Type.NUMBER);
        ref.lower = c.lower;
        ref.upper = c.upper;
        return ref;
    }

    private static void atMost(int limit, JsonNode list, String what) {
        if (list.size() > limit) throw new UserError("At most " + limit + " " + what + " are allowed.");
    }

    private static Object literal(Ref ref, JsonNode v) {
        if (!ref.number) {
            if (!v.isValueNode() || v.isNull()) throw new UserError("Filter value for '" + ref.label + "' must be text.");
            if (v.asText().length() > MAX_TEXT) throw new UserError("A filter value can have at most " + MAX_TEXT + " characters.");
            return v.asText();
        }
        if (!v.isNumber()) throw new UserError("Filter value for '" + ref.label + "' must be a number.");
        return v.asDouble();
    }
}
