/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import java.io.Serializable;
import java.util.HashSet;

/**
 * The different people behind a group, counted apart for every dataset about people in the query. They are tracked only
 * up to the minimum group size: enough to decide, without collecting ids.
 */
final class People implements Serializable {

    private final HashSet<String>[] perDataset;

    /** The people of one row; null for a missing id. */
    @SuppressWarnings("unchecked")
    People(String[] ids) {
        this.perDataset = new HashSet[ids.length];
        for (int i = 0; i < ids.length; i++) {
            this.perDataset[i] = new HashSet<>();
            if (ids[i] != null) this.perDataset[i].add(ids[i]);
        }
    }

    private People(HashSet<String>[] perDataset) {
        this.perDataset = perDataset;
    }

    static People merge(People a, People b, int k) {
        HashSet<String>[] merged = a.perDataset.clone();
        for (int i = 0; i < merged.length; i++) merged[i] = union(a.perDataset[i], b.perDataset[i], k);
        return new People(merged);
    }

    /** At least k different people from every dataset. */
    boolean enough(int k) {
        for (HashSet<String> people : this.perDataset) if (people.size() < k) return false;
        return true;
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
}
