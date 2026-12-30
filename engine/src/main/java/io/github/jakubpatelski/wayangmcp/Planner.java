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
import org.apache.wayang.core.plan.wayangplan.UnaryToUnaryOperator;
import org.apache.wayang.core.plan.wayangplan.WayangPlan;
import org.apache.wayang.core.util.ReflectionUtils;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.TreeSet;
import java.util.UUID;

/** Turns a validated {@link Query} into a platform-agnostic {@link WayangPlan}. */
final class Planner {

    private Planner() {
    }

    /**
     * Read, filter and join. Record layout: [subject, own join key, values of columns..., left join keys...].
     * Every dataset is read into this same layout and fills in only its own columns.
     */
    static MapOperator<?, Record> rows(Query q, List<Query.Ref> columns) {
        List<Query.Ref> refs = new ArrayList<>(columns);
        int firstLeftKey = 2 + refs.size();
        q.joins.forEach(j -> refs.add(j.left));

        int subject = q.main.subject == null ? -1 : q.main.subject.index;
        MapOperator<?, Record> rows = scan(q, 0, refs, subject, -1);

        // One Wayang join per lookup dataset. Its key is unique there, so no row of the main dataset is repeated.
        for (int i = 0; i < q.joins.size(); i++) {
            UnaryToUnaryOperator<?, Record> lookup = scan(q, i + 1, refs, -1, q.joins.get(i).rightKey);
            Privacy.Protection people = q.joins.get(i).dataset.protection;
            if (people != null) lookup = PersonPlanner.fewRowsPerPerson((MapOperator<Record, Record>) lookup, people.maxRows);
            int leftKey = firstLeftKey + i;
            JoinOperator<Record, Record, String> join = new JoinOperator<>(
                    r -> key(r, leftKey, "L"), r -> key(r, 1, "R"), Record.class, Record.class, String.class);
            rows.connectTo(0, join, 0);
            lookup.connectTo(0, join, 1);
            // Each side filled in only its own columns; combine them.
            MapOperator<Tuple2<Record, Record>, Record> merge = new MapOperator<>(t -> {
                Work.JOINED_ROWS.increment();
                return mergeSides(t.field0, t.field1);
            }, ReflectionUtils.specify(Tuple2.class), Record.class);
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
        // A lookup dataset can be about people too: 8 patients of one doctor must not show that doctor's own columns.
        int lookupPeople = 0;
        for (int i = 1; i <= q.joins.size(); i++) {
            Catalog.Column person = q.source(i).subject;
            if (person == null) continue;
            refs.add(new Query.Ref("person", i, person.index, false));
            lookupPeople++;
        }
        MapOperator<?, Record> rows = rows(q, refs);

        ArrayList<Query.Ref> groups = new ArrayList<>(q.groupBy);
        int cells = q.aggregates.size();
        int others = lookupPeople;
        MapOperator<Record, Group> start =
                new MapOperator<>(r -> toGroup(r, groups, cells, others, k), Record.class, Group.class);
        ReduceByOperator<Group, String> reduce =
                new ReduceByOperator<>(Group::keyString, Group::merge, String.class, Group.class);
        LocalCallbackSink<Group> sink = LocalCallbackSink.createCollectingSink(out, Group.class);
        rows.connectTo(0, start, 0);
        start.connectTo(0, reduce, 0);
        reduce.connectTo(0, sink, 0);
        return new WayangPlan(sink);
    }

    /** Read one dataset, apply its filters, and keep only the columns the query needs. */
    static MapOperator<Record, Record> scan(Query q, int sourceNumber, List<Query.Ref> allRefs, int subject, int joinKey) {
        Catalog.Dataset dataset = q.source(sourceNumber);
        ArrayList<Query.Filter> filters = new ArrayList<>();
        for (Query.Filter f : q.filters) if (f.ref.source == sourceNumber) filters.add(f);
        ArrayList<Query.Ref> refs = new ArrayList<>(allRefs);

        // Everything else stays in the file or database.
        TreeSet<Integer> needed = new TreeSet<>();
        if (subject >= 0) needed.add(subject);
        if (joinKey >= 0) needed.add(joinKey);
        for (Query.Filter f : filters) needed.add(f.ref.index);
        for (Query.Ref r : refs) if (r != null && r.source == sourceNumber) needed.add(r.index);

        UnaryToUnaryOperator<?, Record> source = Sources.read(dataset, needed);
        FilterOperator<Record> keep = new FilterOperator<>(cells -> {
            boolean all = true;
            // Test every filter, also after one fails: stopping early makes the time depend on whether a row got that far.
            for (Query.Filter f : filters) all &= f.test(value(cells, f.ref));
            return all;
        }, Record.class);
        MapOperator<Record, Record> project = new MapOperator<>(cells -> {
            Object[] v = new Object[2 + refs.size()];
            // Without a subject column every row counts as its own subject.
            v[0] = subject < 0 ? UUID.randomUUID().toString() : text(cells, subject);
            v[1] = joinKey < 0 ? null : text(cells, joinKey);
            for (int i = 0; i < refs.size(); i++) {
                Query.Ref r = refs.get(i);
                if (r != null && r.source == sourceNumber) v[2 + i] = value(cells, r);
            }
            return new Record(v);
        }, Record.class, Record.class);
        source.connectTo(0, keep, 0);
        keep.connectTo(0, project, 0);
        return project;
    }

    /** SQL semantics: a missing key matches nothing, so the two sides get different placeholders. */
    private static String key(Record r, int field, String side) {
        Object v = r.getField(field);
        return v == null ? "null" + side : "v" + v;
    }

    private static Record mergeSides(Record l, Record r) {
        Object[] v = l.getValues().clone();
        for (int i = 2; i < v.length; i++) if (v[i] == null) v[i] = r.getField(i);
        return new Record(v);
    }

    private static Group toGroup(Record r, List<Query.Ref> groupBy, int cells, int others, int k) {
        int groups = groupBy.size();
        Group g = new Group();
        g.k = k;
        g.rows = 1;
        g.key = new Object[groups];
        for (int i = 0; i < groups; i++) {
            Bucket bucket = groupBy.get(i).bucket;
            g.key[i] = bucket == null ? r.getField(2 + i) : bucket.of(r.getField(2 + i));
        }
        String[] people = new String[1 + others]; // one from every dataset about people
        people[0] = (String) r.getField(0);
        for (int i = 0; i < others; i++) people[1 + i] = (String) r.getField(2 + groups + cells + i);
        g.people = new People(people);
        g.cells = new Group.Cell[cells];
        for (int i = 0; i < cells; i++) {
            Group.Cell c = new Group.Cell();
            Object v = r.getField(2 + groups + i);
            c.people = new People(v == null ? new String[people.length] : people);
            if (v != null) {
                c.n = 1;
                if (v instanceof Double) c.sum = c.min = c.max = (Double) v;
            }
            g.cells[i] = c;
        }
        return g;
    }

    private static String text(Record cells, int index) {
        return index < cells.size() ? cells.getString(index) : null; // a CSV line can be too short
    }

    private static Object value(Record cells, Query.Ref ref) {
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
