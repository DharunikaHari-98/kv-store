package kv;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.stream.Stream;

/** Speed test. Random 16-byte keys and 100-byte values. The folder is wiped first. */
public final class Bench {
    private Bench() {}

    static String key(long id) { return String.format("user%012d", id); }

    static final String VALUE = "v".repeat(100);

    static void wipe(Path dir) throws IOException {
        if (!Files.exists(dir)) return;
        try (Stream<Path> s = Files.walk(dir)) {
            for (Path p : (Iterable<Path>) s.sorted(java.util.Comparator.reverseOrder())::iterator) Files.delete(p);
        }
    }

    public static void run(Path dir) throws Exception {
        wipe(dir);
        final int N = 1_000_000;
        List<Long> ids = new ArrayList<>(N);
        for (long i = 0; i < N; i++) ids.add(i);
        Collections.shuffle(ids, new Random(1)); // random insert order is the hard case

        DB db = DB.open(dir, DB.Options.defaults());
        long t0 = System.nanoTime();
        for (long id : ids) db.put(key(id), VALUE);
        double w = (System.nanoTime() - t0) / 1e9;
        db.waitForCompaction();
        System.out.printf("write   : %,d puts in %.1f s = %,.0f puts/s  (flushes %d, compactions %d, files now %d)%n",
                N, w, N / w, db.counters.flushes.get(), db.counters.compactions.get(), db.tableCount());

        Random r = new Random(2);
        final int R = 200_000;
        int found = 0;
        t0 = System.nanoTime();
        for (int i = 0; i < R; i++) if (db.get(key(r.nextInt(N))) != null) found++;
        double hit = (System.nanoTime() - t0) / 1e9;
        System.out.printf("read hit: %,d gets in %.2f s = %,.0f gets/s  (found %d)%n", R, hit, R / hit, found);
        db.close();

        // Keys that do not exist. Same data, Bloom filter on and off.
        for (boolean bloom : new boolean[] {true, false}) {
            DB d = DB.open(dir, new DB.Options(8L << 20, 6, false, bloom));
            long ws = d.tableReads(), bs = d.bloomSkips();
            Random m = new Random(3);
            int wrong = 0;
            t0 = System.nanoTime();
            for (int i = 0; i < R; i++) if (d.get(key(N + m.nextInt(N))) != null) wrong++;
            double s = (System.nanoTime() - t0) / 1e9;
            System.out.printf("read miss, bloom %-3s: %,d gets in %.2f s = %,.0f gets/s  (file lookups %,d, skipped by bloom %,d, wrong %d)%n",
                    bloom ? "on" : "off", R, s, R / s, d.tableReads() - ws, d.bloomSkips() - bs, wrong);
            d.close();
        }

        // Safe mode: every write is forced to disk.
        wipe(dir);
        DB d = DB.open(dir, new DB.Options(8L << 20, 6, true, true));
        final int S = 5_000;
        t0 = System.nanoTime();
        for (int i = 0; i < S; i++) d.put(key(i), VALUE);
        double fs = (System.nanoTime() - t0) / 1e9;
        System.out.printf("write with fsync on every put: %,d puts in %.2f s = %,.0f puts/s%n", S, fs, S / fs);
        d.close();
        wipe(dir);
    }
}
