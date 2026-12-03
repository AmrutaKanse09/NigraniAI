package ai.nigrani.logs;

import java.nio.file.Path;

/** Settings, read from environment variables (all optional; the defaults run everything on one laptop). */
public record Config(String kafka, String topic, int partitions, int port, Path clientsFile, Path outDir,
                     String sink, String clickhouseUrl, String clickhouseUser, String clickhousePassword) {

    public static Config fromEnv() {
        String sink = env("NIGRANI_SINK", "clickhouse").toLowerCase();
        if (!sink.equals("clickhouse") && !sink.equals("file")) {
            throw new IllegalArgumentException("NIGRANI_SINK must be clickhouse or file (got " + sink + ")");
        }
        return new Config(
                env("NIGRANI_KAFKA", "localhost:9092"),
                env("NIGRANI_TOPIC", "nigrani.logs"),
                Integer.parseInt(env("NIGRANI_TOPIC_PARTITIONS", "3")),
                Integer.parseInt(env("NIGRANI_PORT", "8095")),
                Path.of(env("NIGRANI_CLIENTS", "config/clients.json")),
                Path.of(env("NIGRANI_OUT", "data/out")),
                sink,
                env("NIGRANI_CLICKHOUSE_URL", "http://localhost:8123"),
                env("NIGRANI_CLICKHOUSE_USER", "nigrani"),
                env("NIGRANI_CLICKHOUSE_PASSWORD", "nigrani-local"));
    }

    private static String env(String name, String fallback) {
        String v = System.getenv(name);
        return v == null || v.isBlank() ? fallback : v.trim();
    }
}
