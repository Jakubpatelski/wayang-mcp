/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.data.Tuple2;
import org.apache.wayang.basic.operators.FilterOperator;
import org.apache.wayang.basic.operators.JoinOperator;
import org.apache.wayang.basic.operators.LocalCallbackSink;
import org.apache.wayang.basic.operators.MapOperator;
import org.apache.wayang.basic.operators.ReduceByOperator;
import org.apache.wayang.basic.operators.TextFileSource;
import org.apache.wayang.core.plan.wayangplan.WayangPlan;
import org.apache.wayang.core.util.ReflectionUtils;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.UUID;

/** Turns a validated {@link Query} into a platform-agnostic {@link WayangPlan}. */
final class Planner {

    private Planner() {
    }

    /** Read, filter and join. Record layout: [subject, join key, values of refs...]. */
    static MapOperator<?, Record> rows(Query q, List<Query.Ref> refs) {
        int subject = q.main.subject == null ? -1 : q.main.subject.index;
        MapOperator<String, Record> left = scan(q, false, refs, subject, q.leftKey);
        MapOperator<?, Record> rows = left;

        if (q.joined != null) {
            MapOperator<String, Record> right = scan(q, true, refs, -1, q.rightKey);
            JoinOperator<Record, Record, String> join = new JoinOperator<>(
                    r -> key(r, "L"), r -> key(r, "R"), Record.class, Record.class, String.class);
            left.connectTo(0, join, 0);
            right.connectTo(0, join, 1);
            // Each side filled in only its own columns; combine them.
            MapOperator<Tuple2<Record, Record>, Record> merge = new MapOperator<>(
                    t -> mergeSides(t.field0, t.field1), ReflectionUtils.specify(Tuple2.class), Record.class);
            join.connectTo(0, merge, 0);
            rows = merge;
        }
        return rows;
    }

    /** The plan for exact answers. Datasets protected with noise use {@link PersonPlanner} instead. */
    static WayangPlan plan(Query q, int k, Collection<Group> out) {
        Privacy.requireExactAllowed(q);
        List<Query.Ref> refs = new ArrayList<>(q.groupBy);
        q.aggregates.forEach(a -> refs.add(a.ref));
        MapOperator<?, Record> rows = rows(q, refs);

        int groups = q.groupBy.size();
        int cells = q.aggregates.size();
        MapOperator<Record, Group> start = new MapOperator<>(r -> toGroup(r, groups, cells, k), Record.class, Group.class);
        ReduceByOperator<Group, String> reduce =
                new ReduceByOperator<>(Group::keyString, Group::merge, String.class, Group.class);
        LocalCallbackSink<Group> sink = LocalCallbackSink.createCollectingSink(out, Group.class);
        rows.connectTo(0, start, 0);
        start.connectTo(0, reduce, 0);
        reduce.connectTo(0, sink, 0);
        return new WayangPlan(sink);
    }

    /** Read one file, apply its filters, and keep only the columns the query needs. */
    private static MapOperator<String, Record> scan(Query q, boolean joinedSide, List<Query.Ref> allRefs,
                                                    int subject, int joinKey) {
        Catalog.Dataset dataset = joinedSide ? q.joined : q.main;
        String header = dataset.headerLine;
        ArrayList<Query.Filter> filters = new ArrayList<>();
        for (Query.Filter f : q.filters) if (f.ref.joined == joinedSide) filters.add(f);
        ArrayList<Query.Ref> refs = new ArrayList<>(allRefs);

        TextFileSource source = new TextFileSource(dataset.url);
        FilterOperator<String> keep = new FilterOperator<>(line -> {
            if (line.isEmpty() || Csv.stripBom(line).equals(header)) return false;
            if (filters.isEmpty()) return true;
            List<String> cells = Csv.split(line);
            for (Query.Filter f : filters) if (!f.test(value(cells, f.ref))) return false;
            return true;
        }, String.class);
        MapOperator<String, Record> project = new MapOperator<>(line -> {
            List<String> cells = Csv.split(line);
            Object[] v = new Object[2 + refs.size()];
            // Without a subject column every row counts as its own subject.
            v[0] = subject < 0 ? UUID.randomUUID().toString() : text(cells, subject);
            v[1] = joinKey < 0 ? null : text(cells, joinKey);
            for (int i = 0; i < refs.size(); i++) {
                Query.Ref r = refs.get(i);
                if (r != null && r.joined == joinedSide) v[2 + i] = value(cells, r);
            }
            return new Record(v);
        }, String.class, Record.class);
        source.connectTo(0, keep, 0);
        keep.connectTo(0, project, 0);
        return project;
    }

    /** SQL semantics: a missing key matches nothing, so the two sides get different placeholders. */
    private static String key(Record r, String side) {
        Object v = r.getField(1);
        return v == null ? "null" + side : "v" + v;
    }

    private static Record mergeSides(Record l, Record r) {
        Object[] v = l.getValues().clone();
        for (int i = 2; i < v.length; i++) if (v[i] == null) v[i] = r.getField(i);
        return new Record(v);
    }

    private static Group toGroup(Record r, int groups, int cells, int k) {
        Group g = new Group();
        g.k = k;
        g.rows = 1;
        g.key = new Object[groups];
        for (int i = 0; i < groups; i++) g.key[i] = r.getField(2 + i);
        String subject = (String) r.getField(0);
        if (subject != null) g.subjects.add(subject);
        g.cells = new Group.Cell[cells];
        for (int i = 0; i < cells; i++) {
            Group.Cell c = new Group.Cell();
            Object v = r.getField(2 + groups + i);
            if (v != null) {
                c.n = 1;
                if (subject != null) c.subjects.add(subject);
                if (v instanceof Double) c.sum = c.min = c.max = (Double) v;
            }
            g.cells[i] = c;
        }
        return g;
    }

    private static String text(List<String> cells, int index) {
        String s = index < cells.size() ? cells.get(index).trim() : "";
        return s.isEmpty() ? null : s;
    }

    private static Object value(List<String> cells, Query.Ref ref) {
        String s = text(cells, ref.index);
        if (s == null || !ref.number) return s;
        try {
            double d = Double.parseDouble(s);
            return Double.isFinite(d) ? d : null;
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
