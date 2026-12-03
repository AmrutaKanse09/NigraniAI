package ai.nigrani.logs;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

/**
 * java -jar target/log-service.jar &lt;command&gt;
 * <pre>
 *   all                   receiver + writer in one process (simplest on a laptop)
 *   receiver              only the HTTP front door (POST /ingest, GET /health)
 *   writer                only Kafka → local files
 *   keygen &lt;client_id&gt;    print a new API key and the line for config/clients.json
 *   check &lt;mapping&gt; &lt;file&gt;  try a client's mapping on a log file (no Kafka needed): what passes, what is rejected, what is masked
 * </pre>
 */
public final class Main {
    private static final Logger LOG = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) throws Exception {
        String cmd = args.length > 0 ? args[0] : "all";
        Config cfg = Config.fromEnv();
        switch (cmd) {
            case "keygen" -> keygen(args.length > 1 ? args[1] : "shopsmart");
            case "check" -> {
                if (args.length < 3) {
                    System.err.println("usage: java -jar target/log-service.jar check <mapping.json> <logs.ndjson>");
                    System.exit(2);
                }
                System.exit(Check.run(java.nio.file.Path.of(args[1]), java.nio.file.Path.of(args[2])));
            }
            case "receiver" -> runReceiver(cfg);
            case "writer" -> runWriter(cfg, true);
            case "all" -> {
                Writer w = runWriter(cfg, false);
                runReceiver(cfg);
                LOG.info("writer running alongside the receiver");
                Runtime.getRuntime().addShutdownHook(new Thread(w::stop));
            }
            default -> {
                System.err.println("usage: java -jar target/log-service.jar [all|receiver|writer|keygen <client_id>|check <mapping> <file>]");
                System.exit(2);
            }
        }
    }

    private static void keygen(String clientId) {
        String[] k = ClientRegistry.newKey();
        System.out.println("API key for " + clientId + " (shown once; give it to the client, keep it out of git):");
        System.out.println("  " + k[0]);
        System.out.println();
        System.out.println("Add this to config/clients.json:");
        System.out.println("  { \"client_id\": \"" + clientId + "\", \"key_sha256\": \"" + k[1] + "\", \"rate_limit_per_sec\": 2000, \"mapping_file\": \"mappings/" + clientId + ".json\" }");
    }

    private static void runReceiver(Config cfg) throws Exception {
        ClientRegistry clients = ClientRegistry.load(cfg.clientsFile());
        Topics.ensure(cfg);
        Receiver r = new Receiver(cfg, clients).start();
        Runtime.getRuntime().addShutdownHook(new Thread(r::close));
        LOG.info("receiver listening on http://localhost:{}  (POST /ingest, GET /health) → Kafka {} topic {}", cfg.port(), cfg.kafka(), cfg.topic());
    }

    private static Writer runWriter(Config cfg, boolean block) throws Exception {
        Topics.ensure(cfg);
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.kafka());
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "nigrani-writer");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);        // committed only after the sink stored the batch
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, Writer.BATCH_ROWS);
        // A writer that crashed is noticed after 10 s (default 45 s), so a restarted one takes over quickly.
        p.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10_000);
        p.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 3_000);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        Sink sink = cfg.sink().equals("file")
                ? new FileSink(cfg.outDir())
                : new ClickHouseSink(cfg.clickhouseUrl(), cfg.clickhouseUser(), cfg.clickhousePassword(),
                        cfg.outDir().resolveSibling("dead-letter")).ensureSchema();
        Writer w = new Writer(new KafkaConsumer<>(p), cfg.topic(), sink);
        Thread t = new Thread(() -> {
            try {
                w.run();
            } finally {
                try {
                    sink.close();
                } catch (Exception ignored) {
                    // closing on shutdown
                }
            }
        }, "writer");
        LOG.info("writer reading {} → {}", cfg.topic(), cfg.sink().equals("file") ? cfg.outDir().toAbsolutePath() : cfg.clickhouseUrl() + " " + ClickHouseSink.TABLE);
        if (block) {
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                w.stop();
                try {
                    t.join(10_000);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            }));
            t.start();
            t.join();
        } else {
            t.start();
        }
        return w;
    }

    private Main() {}
}
