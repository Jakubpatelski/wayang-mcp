package io.github.jakubpatelski.wayangmcp;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

/**
 * Runs one query on Flink, Spark and Java by turns inside a single Java process. The normal server cannot show this,
 * because Wayang usually picks the same platform every time. Started by test_flink.py.
 */
public class OneProcess {

    public static void main(String[] args) throws Exception {
        ObjectMapper json = new ObjectMapper();
        Path folder = Path.of(args[0]);
        Object expected = null;
        for (String platform : new String[]{"flink", "spark", "java", "spark", "flink"}) {
            Path file = folder.resolve("catalog-" + platform + ".json");
            Engine engine = new Engine(Catalog.load(file));
            Map<String, Object> reply = engine.handle(json.readTree(Files.readString(folder.resolve("request.json"))));
            // As text, because every run makes new lists. The query is ordered, so equal answers give equal text.
            String rows = reply.get("rows").toString();
            String used = reply.get("platforms_used").toString().toLowerCase();
            System.err.println("  " + used + " " + rows);
            if (!used.contains(platform)) throw new AssertionError("asked for " + platform + ", ran on " + used);
            if (expected != null && !expected.equals(rows)) throw new AssertionError("answers differ");
            expected = rows;
        }
        System.exit(0); // Spark keeps threads running
    }
}
