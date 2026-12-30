/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import java.io.Serializable;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;

/**
 * A few things of one person, drawn at random: those with the lowest tickets. A ticket is a hash of the thing, the
 * person and a secret that is new for every question. So the choice depends on this person's own data only, and it is
 * the same when a platform repeats a step, for example after a failure.
 */
final class Draw<T> implements Serializable {

    final String person;
    /** Lowest ticket first; tickets.get(i) belongs to items.get(i). */
    final ArrayList<Long> tickets = new ArrayList<>();
    final ArrayList<T> items = new ArrayList<>();

    Draw(String person) {
        this.person = person;
    }

    static <T> Draw<T> of(String person, T item, byte[] secret, String text) {
        Draw<T> draw = new Draw<>(person);
        draw.tickets.add(ticket(secret, person.length() + ":" + person + text));
        draw.items.add(item);
        return draw;
    }

    static <T> Draw<T> merge(Draw<T> a, Draw<T> b, int limit) {
        // Usually the draw is full and the new ticket is too high. This keeps the work small for someone with much data.
        if (a.full(limit) && b.tickets.get(0) >= a.tickets.get(limit - 1)) return a;
        if (b.full(limit) && a.tickets.get(0) >= b.tickets.get(limit - 1)) return b;
        Draw<T> both = new Draw<>(a.person);
        for (int i = 0, j = 0; both.items.size() < limit && (i < a.items.size() || j < b.items.size()); ) {
            boolean fromA = j == b.items.size() || (i < a.items.size() && a.tickets.get(i) <= b.tickets.get(j));
            both.tickets.add(fromA ? a.tickets.get(i) : b.tickets.get(j));
            both.items.add(fromA ? a.items.get(i++) : b.items.get(j++));
        }
        return both;
    }

    private boolean full(int limit) {
        return this.items.size() == limit;
    }

    private static long ticket(byte[] secret, String text) {
        try {
            MessageDigest hash = MessageDigest.getInstance("SHA-256");
            hash.update(secret);
            return ByteBuffer.wrap(hash.digest(text.getBytes(StandardCharsets.UTF_8))).getLong();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
