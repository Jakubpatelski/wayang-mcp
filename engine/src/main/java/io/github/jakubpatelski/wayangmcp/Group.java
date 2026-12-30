/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import java.io.Serializable;
import java.util.Arrays;
import java.util.HashSet;

/** Partial result for one group. Merging is associative, so any platform can combine groups in any order. */
public class Group implements Serializable {

    Object[] key;
    /** Distinct subjects, tracked only up to the minimum group size: enough to decide, without collecting ids. */
    HashSet<String> subjects = new HashSet<>();
    long rows;
    Cell[] cells;
    int k;

    static class Cell implements Serializable {
        long n;
        double sum;
        double min = Double.POSITIVE_INFINITY;
        double max = Double.NEGATIVE_INFINITY;
        HashSet<String> subjects = new HashSet<>();
    }

    String keyString() {
        return keyString(this.key);
    }

    static String keyString(Object[] key) {
        StringBuilder b = new StringBuilder();
        for (Object o : key) {
            String s = String.valueOf(o);
            b.append(o == null ? "n" : "v").append(s.length()).append(':').append(s);
        }
        return b.toString();
    }

    static Group merge(Group a, Group b) {
        Group g = new Group();
        g.key = a.key;
        g.k = a.k;
        g.rows = a.rows + b.rows;
        g.subjects = union(a.subjects, b.subjects, a.k);
        g.cells = new Cell[a.cells.length];
        for (int i = 0; i < g.cells.length; i++) {
            Cell x = a.cells[i], y = b.cells[i], c = new Cell();
            c.n = x.n + y.n;
            c.sum = x.sum + y.sum;
            c.min = Math.min(x.min, y.min);
            c.max = Math.max(x.max, y.max);
            c.subjects = union(x.subjects, y.subjects, a.k);
            g.cells[i] = c;
        }
        return g;
    }

    private static HashSet<String> union(HashSet<String> a, HashSet<String> b, int k) {
        HashSet<String> big = a.size() >= b.size() ? a : b;
        if (big.size() >= k) return big;
        HashSet<String> u = new HashSet<>(big);
        for (String s : big == a ? b : a) {
            if (u.size() >= k) break;
            u.add(s);
        }
        return u;
    }

    @Override
    public String toString() {
        return Arrays.toString(this.key);
    }
}
