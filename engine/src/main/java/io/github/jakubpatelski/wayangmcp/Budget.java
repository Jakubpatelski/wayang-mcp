/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.Console;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Map;
import java.util.function.Function;

/**
 * How much has been asked about each dataset. Kept in privacy-budget.json next to the catalog, so a restart does not
 * reset it. The file holds only paths and totals, no data. No MCP tool can reset it; a person can, with {@link #main}.
 */
final class Budget {

    static final String FILE = "privacy-budget.json";
    /**
     * Every question also adds {@link NoisyQuery#DELTA}, however small its epsilon is. With at most 100 questions, all
     * of them together stay at 0.0001.
     */
    static final int MAX_QUESTIONS = 100;
    /** Exact decimals, so that ten times 0.1 is exactly 1. */
    private static final ObjectMapper JSON = new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);

    private final Path file;
    private final BigDecimal limit;

    Budget(Path folder, BigDecimal limit) {
        this.file = folder.resolve(FILE);
        this.limit = limit;
    }

    /**
     * Pay for one question on every dataset it uses, or on none of them. Call this BEFORE running the question, so that
     * it counts even if the program crashes. There is no refund: a failure can also say something about the data.
     *
     * @param datasets budget key -> dataset name to show in messages
     */
    void spend(Map<String, String> datasets, BigDecimal epsilon) {
        locked(root -> {
            datasets.forEach((key, name) -> {
                if (spent(root, key).add(epsilon).compareTo(this.limit) > 0 || asked(root, key) >= MAX_QUESTIONS) {
                    throw new UserError("The privacy budget of '" + name + "' is used up, so new questions about it cannot be "
                            + "answered. Exact repeats of recent questions still work. Only the owner of the data can reset "
                            + "the budget.");
                }
            });
            for (String key : datasets.keySet()) {
                BigDecimal total = spent(root, key).add(epsilon);
                long questions = asked(root, key) + 1;
                root.withObject("/datasets").putObject(key).put("epsilon_spent", total).put("questions", questions);
            }
            write(root);
            return null;
        });
    }

    BigDecimal remaining(String key) {
        return locked(root -> this.limit.subtract(spent(root, key)).max(BigDecimal.ZERO));
    }

    long questionsLeft(String key) {
        return locked(root -> Math.max(0, MAX_QUESTIONS - asked(root, key)));
    }

    private static long asked(JsonNode root, String key) {
        JsonNode entry = root.path("datasets").path(key);
        if (entry.isMissingNode()) return 0;
        JsonNode questions = entry.path("questions");
        if (!questions.isIntegralNumber() || questions.asLong() < 0) throw new IllegalStateException("damaged " + FILE);
        return questions.asLong();
    }

    private static BigDecimal spent(JsonNode root, String key) {
        JsonNode entry = root.path("datasets").path(key);
        if (entry.isMissingNode()) return BigDecimal.ZERO;
        JsonNode spent = entry.path("epsilon_spent");
        // A damaged entry must not count as "nothing spent".
        if (!spent.isNumber() || spent.decimalValue().signum() < 0) throw new IllegalStateException("damaged " + FILE);
        return spent.decimalValue();
    }

    /**
     * Read the file and do something with it while no other process can. Two AI apps can use the same catalog at once.
     * Any problem with the file means no answer: forgetting what was spent would be unsafe.
     */
    private <T> T locked(Function<ObjectNode, T> action) {
        Path lock = this.file.resolveSibling("privacy-budget.lock");
        try (FileChannel channel = FileChannel.open(lock, StandardOpenOption.CREATE, StandardOpenOption.WRITE)) {
            channel.lock(); // released when the channel closes, also after a crash
            // Only a missing file means that nothing was asked yet.
            JsonNode root = Files.exists(this.file) ? JSON.readTree(this.file.toFile()) : JSON.readTree("{\"datasets\": {}}");
            if (!root.path("datasets").isObject()) throw new IllegalStateException("damaged " + FILE);
            return action.apply((ObjectNode) root);
        } catch (IOException | IllegalStateException e) {
            e.printStackTrace();
            throw new UserError("The privacy budget cannot be read or saved, so the question was not run. "
                    + "The owner of the data can find details in the server log.");
        }
    }

    /** Write a new file and swap it in, so a crash leaves either the old or the new file, never half of one. */
    private void write(ObjectNode root) {
        Path temporary = this.file.resolveSibling("privacy-budget.tmp");
        try {
            try (FileChannel out = FileChannel.open(temporary, StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
                ByteBuffer bytes = ByteBuffer.wrap(JSON.writerWithDefaultPrettyPrinter().writeValueAsBytes(root));
                while (bytes.hasRemaining()) out.write(bytes);
                out.force(true); // really on the disk, not only in memory
            }
            Files.move(temporary, this.file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
        try (FileChannel folder = FileChannel.open(this.file.getParent(), StandardOpenOption.READ)) {
            folder.force(true); // also the new file name; Windows cannot do this and does not need it
        } catch (IOException ignored) {
        }
    }

    /**
     * For the owner of the data: show the budgets, or reset one. It needs a real terminal and a typed confirmation, so
     * a program or AI app does not reset it by accident. Someone with full access to this computer still could.
     */
    public static void main(String[] args) throws IOException {
        Console console = System.console();
        if (console == null || args.length != 1) {
            System.err.println("Run this yourself in a terminal, with the path of the catalog.");
            System.exit(1);
        }
        Path folder = Paths.get(args[0]).toRealPath().getParent();
        Budget budget = new Budget(folder, BigDecimal.ZERO);
        budget.locked(root -> {
            console.printf("%s%n", root.toPrettyString());
            return null;
        });
        String key = console.readLine("Dataset file to reset (Enter for none): ");
        if (key == null || key.isEmpty()) return;
        console.printf("After a reset, new answers can be combined with the old ones to learn more about people.%n");
        if (!"reset".equals(console.readLine("Type reset to continue: "))) return;
        boolean found = budget.locked(root -> {
            if (root.withObject("/datasets").remove(key) == null) return false;
            budget.write(root);
            return true;
        });
        console.printf(found ? "Done.%n" : "No such dataset file; nothing changed.%n");
    }
}
