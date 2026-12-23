package kv;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.Executors;

/**
 * serve        dir [port]        HTTP API on 127.0.0.1
 * bench        dir               speed test (dir is wiped first)
 * crash-write  dir               writes key0, key1, ... and prints each number after the write returns (for the crash test)
 * crash-verify dir lastAcked     checks that every acknowledged write survived
 */
public class Main {
    public static void main(String[] a) throws Exception {
        if (a.length < 2) { usage(); return; }
        switch (a[0]) {
            case "serve" -> serve(Path.of(a[1]), a.length > 2 ? Integer.parseInt(a[2]) : 8100);
            case "bench" -> Bench.run(Path.of(a[1]));
            case "crash-write" -> crashWrite(Path.of(a[1]));
            case "crash-verify" -> System.exit(crashVerify(Path.of(a[1]), Long.parseLong(a[2])) ? 0 : 1);
            default -> usage();
        }
    }

    static void usage() { System.out.println("usage: serve <dir> [port] | bench <dir> | crash-write <dir> | crash-verify <dir> <lastAcked>"); }

    static String crashKey(long i) { return String.format("key%012d", i); }

    static String crashValue(long i) { return "value-" + i + "-" + "x".repeat((int) (i % 50)); }

    static void crashWrite(Path dir) throws IOException {
        // small memory table so flushes and compactions happen while we are being killed
        try (DB db = DB.open(dir, new DB.Options(256 * 1024, 4, false, true))) {
            for (long i = 0; ; i++) {
                db.put(crashKey(i), crashValue(i));
                System.out.println(i); // only printed after put() returned = acknowledged
                System.out.flush();
            }
        }
    }

    static boolean crashVerify(Path dir, long lastAcked) throws IOException {
        try (DB db = DB.open(dir, DB.Options.defaults())) {
            long missing = 0;
            for (long i = 0; i <= lastAcked; i++) {
                if (!crashValue(i).equals(db.get(crashKey(i)))) {
                    if (missing++ < 5) System.out.println("MISSING " + crashKey(i));
                }
            }
            System.out.println("checked " + (lastAcked + 1) + " acknowledged writes, missing " + missing);
            return missing == 0;
        }
    }

    static void serve(Path dir, int port) throws IOException {
        DB db = DB.open(dir, DB.Options.defaults());
        String bind = System.getenv("BIND_ADDRESS") == null ? "127.0.0.1" : System.getenv("BIND_ADDRESS");
        HttpServer s = HttpServer.create(new InetSocketAddress(bind, port), 0);
        s.setExecutor(Executors.newFixedThreadPool(8));
        s.createContext("/kv/", ex -> {
            String key = ex.getRequestURI().getPath().substring("/kv/".length());
            if (key.isEmpty() || key.length() > 1024) { send(ex, 400, "key must be 1 to 1024 characters"); return; }
            switch (ex.getRequestMethod()) {
                case "PUT" -> {
                    byte[] body = ex.getRequestBody().readNBytes(1 << 20);
                    db.put(key, new String(body, StandardCharsets.UTF_8));
                    send(ex, 204, "");
                }
                case "GET" -> {
                    String v = db.get(key);
                    if (v == null) send(ex, 404, "not found"); else send(ex, 200, v);
                }
                case "DELETE" -> { db.delete(key); send(ex, 204, ""); }
                default -> send(ex, 405, "use GET, PUT or DELETE");
            }
        });
        s.createContext("/scan", ex -> {
            String q = ex.getRequestURI().getRawQuery();
            String from = param(q, "from"), to = param(q, "to");
            int limit = 100;
            try { String l = param(q, "limit"); if (l != null) limit = Math.max(1, Math.min(1000, Integer.parseInt(l))); } catch (NumberFormatException ignored) { }
            List<Entry> r = db.scan(from, to, limit);
            StringBuilder sb = new StringBuilder();
            for (Entry e : r) sb.append(e.key()).append('\t').append(e.value().replace('\n', ' ')).append('\n');
            send(ex, 200, sb.toString());
        });
        s.createContext("/stats", ex -> send(ex, 200, db.stats()));
        s.start();
        System.out.println("kv-store on http://" + bind + ":" + port + " data=" + dir);
    }

    static String param(String q, String name) {
        if (q == null) return null;
        for (String kv : q.split("&")) {
            int i = kv.indexOf('=');
            if (i > 0 && kv.substring(0, i).equals(name)) return java.net.URLDecoder.decode(kv.substring(i + 1), StandardCharsets.UTF_8);
        }
        return null;
    }

    static void send(HttpExchange ex, int code, String body) throws IOException {
        byte[] b = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
        if (code == 204) { ex.sendResponseHeaders(204, -1); ex.close(); return; }
        ex.sendResponseHeaders(code, b.length);
        ex.getResponseBody().write(b);
        ex.close();
    }
}
