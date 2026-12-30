/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Minimal CSV line splitter: quoted cells and doubled quotes, but no line breaks inside cells. Like Python's reader, it
 * treats a quote as special only at the start of a cell, so an inch mark such as 5" cannot shift the columns.
 */
final class Csv {

    private static final AtomicLong DROPPED = new AtomicLong();

    private Csv() {
    }

    /**
     * The cells of a data line, or null if it has more or fewer cells than the header. In such a line, nobody knows
     * which cell belongs to which column, and a hidden value could end up in a public one.
     */
    static List<String> row(String line, int columns) {
        List<String> cells = split(line);
        if (cells.size() == columns) return cells;
        DROPPED.incrementAndGet();
        return null;
    }

    /** For the local log only: the number depends on the data. */
    static void logDropped() {
        long n = DROPPED.getAndSet(0);
        if (n > 0) System.err.println("Left out " + n + " CSV lines that do not have as many cells as the first line.");
    }

    /** Excel puts an invisible mark (BOM) at the start of UTF-8 files; it is not part of the first column name. */
    static String stripBom(String line) {
        return line.startsWith("\uFEFF") ? line.substring(1) : line;
    }

    /** The first line, or null if the file is empty. */
    static String header(Path file) throws IOException {
        try (BufferedReader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            String line = reader.readLine();
            return line == null ? null : stripBom(line);
        }
    }

    static List<String> split(String line) {
        List<String> cells = new ArrayList<>();
        StringBuilder cell = new StringBuilder();
        boolean quoted = false;
        boolean start = true;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            boolean first = start;
            start = false;
            if (quoted) {
                if (c != '"') cell.append(c);
                else if (i + 1 < line.length() && line.charAt(i + 1) == '"') { cell.append('"'); i++; }
                else quoted = false;
            } else if (c == '"' && first) quoted = true;
            else if (c == ',') { cells.add(cell.toString()); cell.setLength(0); start = true; }
            else cell.append(c);
        }
        cells.add(cell.toString());
        return cells;
    }
}
