/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import java.math.BigDecimal;
import java.math.MathContext;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** How values change over the buckets. Its only input is rows that were already released, so it reveals nothing extra. */
final class Trend {

    private Trend() {
    }

    /** One trend per aggregate, and per combination of the other group-by columns. */
    static List<Object> of(Query q, List<List<Object>> released) {
        int axis = 0;
        while (q.groupBy.get(axis).bucket == null) axis++;
        Bucket bucket = q.groupBy.get(axis).bucket;

        Map<List<Object>, List<List<Object>>> series = new LinkedHashMap<>();
        for (List<Object> row : released) {
            if (row.get(axis) == null) continue; // rows without a date or number have no place on the line
            List<Object> others = new ArrayList<>(row.subList(0, q.groupBy.size()));
            others.remove(axis);
            series.computeIfAbsent(others, x -> new ArrayList<>()).add(row);
        }

        List<String> labels = q.labels();
        List<Object> trends = new ArrayList<>();
        for (Map.Entry<List<Object>, List<List<Object>>> s : series.entrySet()) {
            Map<String, Object> group = new LinkedHashMap<>();
            for (int i = 0, o = 0; i < q.groupBy.size(); i++) if (i != axis) group.put(labels.get(i), s.getKey().get(o++));
            for (int column = q.groupBy.size(); column < labels.size(); column++) {
                trends.add(line(group, labels.get(column), bucket, s.getValue(), axis, column));
            }
        }
        return trends;
    }

    private static Map<String, Object> line(Map<String, Object> group, String label, Bucket bucket,
                                            List<List<Object>> rows, int axis, int column) {
        List<List<Object>> points = new ArrayList<>();
        for (List<Object> row : rows) if (row.get(column) != null) points.add(row); // null: withheld value
        points.sort((a, b) -> Double.compare(bucket.position(a.get(axis)), bucket.position(b.get(axis))));

        Map<String, Object> trend = Engine.ordered("of", label, "group", group, "buckets_used", points.size());
        if (points.size() < 2) return trend; // no line through a single point

        List<Object> first = points.get(0), last = points.get(points.size() - 1);
        double start = bucket.position(first.get(axis));
        double steps = bucket.position(last.get(axis)) - start;
        // Least squares: the straight line that lies closest to all points.
        double meanX = 0, meanY = 0;
        for (List<Object> p : points) {
            meanX += (bucket.position(p.get(axis)) - start) / points.size();
            meanY += number(p.get(column)) / points.size();
        }
        double xy = 0, xx = 0;
        for (List<Object> p : points) {
            double dx = bucket.position(p.get(axis)) - start - meanX;
            xy += dx * (number(p.get(column)) - meanY);
            xx += dx * dx;
        }
        trend.putAll(Engine.ordered(
                "first_bucket", first.get(axis), "first", first.get(column),
                "last_bucket", last.get(axis), "last", last.get(column),
                "slope_per_bucket", tidy(xy / xx),
                "average_change_per_bucket", tidy((number(last.get(column)) - number(first.get(column))) / steps)));
        return trend;
    }

    private static double number(Object value) {
        return ((Number) value).doubleValue();
    }

    /** Hides the noise in the last digits of a double. */
    private static double tidy(double d) {
        return Double.isFinite(d) ? new BigDecimal(d).round(new MathContext(10)).doubleValue() : 0;
    }
}
