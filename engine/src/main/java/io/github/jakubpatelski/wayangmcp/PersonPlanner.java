/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.operators.FlatMapOperator;
import org.apache.wayang.basic.operators.LocalCallbackSink;
import org.apache.wayang.basic.operators.MapOperator;
import org.apache.wayang.basic.operators.ReduceByOperator;
import org.apache.wayang.core.plan.wayangplan.WayangPlan;
import org.apache.wayang.core.util.ReflectionUtils;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * The Wayang plan for noise mode. Noise can only hide a person whose influence is limited, so before adding people up:
 * <ol>
 *   <li>all rows of one person in one group become one part, with every value moved inside the administrator's bounds;
 *   <li>a part that stands for too many rows is scaled down;
 *   <li>a person who is in too many groups stays in a few, chosen at random.
 * </ol>
 * This happens after the join, so a join cannot multiply a person either.
 */
final class PersonPlanner {

    private PersonPlanner() {
    }

    /**
     * How the values of one aggregate are added up: in whole steps, because sums of doubles depend on the order of the
     * rows, and their rounding errors can be larger than the sensitivity says.
     */
    static final class Measure implements Serializable {
        final boolean everyRow;
        final double lower;
        final double upper;
        /** Subtracted from every value. For an average this is the middle of the bounds, which halves the noise or better. */
        final double offset;
        /** The size of one step, a power of two. */
        final double step;
        /** The most steps, up or down, that one row can add. */
        final long maxSteps;

        Measure(Query.Aggregate a) {
            this.everyRow = a.ref == null;
            boolean sums = !a.fn.equals("count");
            this.lower = sums ? a.ref.lower : 0;
            this.upper = sums ? a.ref.upper : 0;
            this.offset = a.fn.equals("avg") ? (this.lower + this.upper) / 2 : 0;
            double largest = Math.max(Math.abs(this.lower - this.offset), Math.abs(this.upper - this.offset));
            // About a million steps: far finer than the noise, and far from overflowing a long.
            this.step = sums ? Math.scalb(1.0, Math.getExponent(largest) - 19) : 1;
            this.maxSteps = sums ? (long) Math.ceil(largest / this.step) : 0;
        }

        long steps(Object value) {
            if (!(value instanceof Double) || this.maxSteps == 0) return 0;
            double inside = Math.max(this.lower, Math.min(this.upper, (Double) value));
            return clamp(Math.round((inside - this.offset) / this.step), this.maxSteps);
        }
    }

    /** What one person adds to one group; after the last step, what all people together add to it. */
    static final class Part implements Serializable {
        Object[] key;
        String person;
        long people;
        long[] n;
        long[] steps;

        Part(Object[] key, int measures) {
            this.key = key;
            this.n = new long[measures];
            this.steps = new long[measures];
        }

        String groupKey() {
            return Group.keyString(this.key);
        }

        /** Exact whole-number additions, so the order in which a platform combines parts does not matter. */
        static Part add(Part a, Part b) {
            Part sum = new Part(a.key, a.n.length);
            sum.person = a.person;
            sum.people = a.people + b.people;
            for (int i = 0; i < a.n.length; i++) {
                sum.n[i] = a.n[i] + b.n[i];
                sum.steps[i] = a.steps[i] + b.steps[i];
            }
            return sum;
        }
    }

    static WayangPlan plan(Query q, ArrayList<Measure> measures, Privacy.Protection limits, Collection<Part> out) {
        List<Query.Ref> refs = new ArrayList<>(q.groupBy);
        q.aggregates.forEach(a -> refs.add(a.ref));
        MapOperator<?, Record> rows = Planner.rows(q, refs);

        if (q.groupBy.stream().anyMatch(r -> r.bucket != null)) throw new IllegalStateException("buckets are not supported");
        int groups = q.groupBy.size();
        int maxRows = limits.maxRows;
        int maxGroups = limits.maxGroups;
        byte[] seed = Noise.seed(); // new for every question, so the choice of groups cannot be predicted

        // A row without a person is left out: nobody can say how many such rows belong together.
        FlatMapOperator<Record, Part> start = new FlatMapOperator<>(
                r -> r.getField(0) == null ? List.of() : List.of(toPart(r, groups, measures)), Record.class, Part.class);
        ReduceByOperator<Part, String> perPersonAndGroup = new ReduceByOperator<>(
                p -> p.person.length() + ":" + p.person + p.groupKey(), Part::add, String.class, Part.class);
        Class<Draw<Part>> draw = ReflectionUtils.specify(Draw.class);
        MapOperator<Part, Draw<Part>> limitRows = new MapOperator<>(
                p -> Draw.of(p.person, limitRows(p, measures, maxRows), seed, p.groupKey()), Part.class, draw);
        ReduceByOperator<Draw<Part>, String> limitGroups = new ReduceByOperator<>(
                d -> d.person, (a, b) -> Draw.merge(a, b, maxGroups), String.class, draw);
        FlatMapOperator<Draw<Part>, Part> parts = new FlatMapOperator<>(d -> d.items, draw, Part.class);
        ReduceByOperator<Part, String> perGroup =
                new ReduceByOperator<>(Part::groupKey, Part::add, String.class, Part.class);
        LocalCallbackSink<Part> sink = LocalCallbackSink.createCollectingSink(out, Part.class);
        rows.connectTo(0, start, 0);
        start.connectTo(0, perPersonAndGroup, 0);
        perPersonAndGroup.connectTo(0, limitRows, 0);
        limitRows.connectTo(0, limitGroups, 0);
        limitGroups.connectTo(0, parts, 0);
        parts.connectTo(0, perGroup, 0);
        perGroup.connectTo(0, sink, 0);
        return new WayangPlan(sink);
    }

    /**
     * For a lookup dataset about people, before the join: keep a few rows per person. Someone with 6000 rows in both
     * datasets would otherwise have 36 million joined rows, and the time would show that this person matches the filters.
     *
     * <p>The guarantee stays the same. The join matches on the person, so the joined rows of one person still depend on
     * nobody else, and the limits in {@link #plan} are applied to them afterwards.
     */
    static FlatMapOperator<Draw<Record>, Record> fewRowsPerPerson(MapOperator<Record, Record> lookup, int maxRows) {
        byte[] seed = Noise.seed();
        Class<Draw<Record>> draw = ReflectionUtils.specify(Draw.class);
        FlatMapOperator<Record, Draw<Record>> start = new FlatMapOperator<>(r -> {
            String person = (String) r.getField(1); // the join key
            if (person == null) return List.of(); // matches nobody
            Object[] row = r.getValues().clone();
            row[0] = null; // not used in a lookup dataset
            return List.of(Draw.of(person, r, seed, Group.keyString(row)));
        }, Record.class, draw);
        ReduceByOperator<Draw<Record>, String> few = new ReduceByOperator<>(
                d -> d.person, (a, b) -> Draw.merge(a, b, maxRows), String.class, draw);
        FlatMapOperator<Draw<Record>, Record> rows = new FlatMapOperator<>(d -> d.items, draw, Record.class);
        lookup.connectTo(0, start, 0);
        start.connectTo(0, few, 0);
        few.connectTo(0, rows, 0);
        return rows;
    }

    private static Part toPart(Record r, int groups, List<Measure> measures) {
        Object[] key = new Object[groups];
        for (int i = 0; i < groups; i++) key[i] = r.getField(2 + i);
        Part p = new Part(key, measures.size());
        p.person = (String) r.getField(0);
        for (int i = 0; i < measures.size(); i++) {
            Object value = r.getField(2 + groups + i);
            if (value == null && !measures.get(i).everyRow) continue;
            p.n[i] = 1;
            p.steps[i] = measures.get(i).steps(value);
        }
        return p;
    }

    /** Someone with 60 rows and a limit of 1 counts as one row that has the average of the 60 values. */
    static Part limitRows(Part all, List<Measure> measures, int maxRows) {
        Part p = new Part(all.key, all.n.length);
        p.person = all.person;
        p.people = 1;
        for (int i = 0; i < p.n.length; i++) {
            p.n[i] = Math.min(all.n[i], maxRows);
            long steps = all.n[i] <= maxRows ? all.steps[i] : Math.round((double) all.steps[i] * maxRows / all.n[i]);
            p.steps[i] = clamp(steps, maxRows * measures.get(i).maxSteps);
        }
        return p;
    }

    private static long clamp(long value, long limit) {
        return Math.max(-limit, Math.min(limit, value));
    }
}
