package kv;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

/** Plain test runner. No test library needed. Exit code 1 if a test fails. */
public class AllTests {
    static int failed = 0, passed = 0;

    static void check(String name, boolean ok) {
        if (ok) { passed++; System.out.println("PASS " + name); }
        else { failed++; System.out.println("FAIL " + name); }
    }

    static DB.Options tiny() { return new DB.Options(2048, 3, false, true); } // flushes and compacts all the time

    static Path tmp() throws IOException { return Files.createTempDirectory("kvtest"); }

    public static void main(String[] args) throws Exception {
        bloom();
        sstable();
        merge();
        wal();
        basics();
        persistence();
        compaction();
        scan();
        crashRecovery();
        randomVsModel();
        System.out.println(passed + " passed, " + failed + " failed");
        if (failed > 0) System.exit(1);
    }

    static void bloom() {
        Bloom b = new Bloom(10_000);
        for (int i = 0; i < 10_000; i++) b.add(("k" + i).getBytes(StandardCharsets.UTF_8));
        boolean noMiss = true;
        for (int i = 0; i < 10_000; i++) noMiss &= b.mightContain(("k" + i).getBytes(StandardCharsets.UTF_8));
        int fp = 0;
        for (int i = 0; i < 10_000; i++) if (b.mightContain(("other" + i).getBytes(StandardCharsets.UTF_8))) fp++;
        check("bloom never forgets an added key", noMiss);
        check("bloom false positives under 3% (was " + fp / 100.0 + "%)", fp < 300);
    }

    static void sstable() throws IOException {
        Path d = tmp();
        List<Entry> es = new ArrayList<>();
        for (int i = 0; i < 1000; i++) es.add(new Entry(String.format("k%05d", i * 2), i % 10 == 0 ? null : "v" + i));
        SSTable t = SSTable.write(d.resolve("a.sst"), es.iterator(), es.size(), false);
        DB.Counters c = new DB.Counters();
        check("table finds first, middle and last key", t.get("k00000", true, c) != null && t.get("k00998", true, c).value().equals("v499")
                && t.get("k01998", true, c).value().equals("v999"));
        check("table keeps tombstones", t.get("k00000", true, c).isTombstone());
        check("table says null for a missing key", t.get("k00001", false, c) == null && t.get("zzz", false, c) == null && t.get("a", false, c) == null);
        Iterator<Entry> it = t.iterator("k00501");
        check("table iterator starts at the first key >= from", it.next().key().equals("k00502"));
        check("table count", t.count == 1000);
        SSTable re = SSTable.open(d.resolve("a.sst"));
        check("table reopens", re.get("k00998", true, c).value().equals("v499"));
        SSTable empty = SSTable.write(d.resolve("e.sst"), new ArrayList<Entry>().iterator(), 0, false);
        check("empty table works", empty.count == 0 && empty.get("x", true, c) == null && !empty.iterator(null).hasNext());
    }

    static void merge() {
        List<Entry> newer = List.of(new Entry("b", "new"), new Entry("c", null), new Entry("e", "e1"));
        List<Entry> older = List.of(new Entry("a", "a0"), new Entry("b", "old"), new Entry("c", "c0"), new Entry("d", "d0"));
        MergeIterator m = new MergeIterator(List.of(newer.iterator(), older.iterator()));
        StringBuilder sb = new StringBuilder();
        while (m.hasNext()) { Entry e = m.next(); sb.append(e.key()).append('=').append(e.value()).append(' '); }
        check("merge: newer wins, deleted key hidden, order kept", sb.toString().trim().equals("a=a0 b=new d=d0 e=e1"));
    }

    static void wal() throws IOException {
        Path d = tmp();
        Path f = d.resolve("wal.log");
        try (Wal w = new Wal(f, false)) {
            w.append("a", "1");
            w.append("b", null);
            w.append("c", "3");
        }
        Wal.Replay r = Wal.replay(f);
        check("log replays all records", r.entries().size() == 3 && r.entries().get(1).isTombstone() && r.goodBytes() == Files.size(f));
        long good = Files.size(f);
        Files.write(f, new byte[] {0, 0, 0, 20, 1, 2, 3}, java.nio.file.StandardOpenOption.APPEND); // half-written record
        Wal.Replay torn = Wal.replay(f);
        check("log ignores a torn last record", torn.entries().size() == 3 && torn.goodBytes() == good);
        byte[] all = Files.readAllBytes(f);
        all[12] ^= 0x55; // flip a bit inside the first record
        Files.write(f, all);
        check("log stops at a corrupt record", Wal.replay(f).entries().isEmpty());
    }

    static void basics() throws Exception {
        try (DB db = DB.open(tmp(), tiny())) {
            db.put("a", "1");
            check("put then get", "1".equals(db.get("a")));
            db.put("a", "2");
            check("overwrite", "2".equals(db.get("a")));
            db.delete("a");
            check("delete", db.get("a") == null);
            check("missing key", db.get("nope") == null);
            for (int i = 0; i < 2000; i++) db.put("key" + i, "val" + i);
            boolean all = true;
            for (int i = 0; i < 2000; i++) all &= ("val" + i).equals(db.get("key" + i));
            check("2000 keys across many flushes", all && db.counters.flushes.get() > 5);
        }
    }

    static void persistence() throws Exception {
        Path d = tmp();
        try (DB db = DB.open(d, tiny())) {
            for (int i = 0; i < 500; i++) db.put("k" + i, "v" + i);
            db.delete("k7");
        }
        try (DB db = DB.open(d, tiny())) {
            boolean ok = true;
            for (int i = 0; i < 500; i++) if (i != 7) ok &= ("v" + i).equals(db.get("k" + i));
            check("data survives close and reopen", ok && db.get("k7") == null);
        }
    }

    static void compaction() throws Exception {
        Path d = tmp();
        try (DB db = DB.open(d, tiny())) {
            for (int round = 0; round < 5; round++) for (int i = 0; i < 300; i++) db.put("k" + i, "round" + round);
            for (int i = 0; i < 300; i += 2) db.delete("k" + i);
            for (int i = 0; i < 400; i++) db.put("filler" + i, "x");
            db.waitForCompaction();
            check("compaction ran", db.counters.compactions.get() > 0);
            check("few files remain after compaction", db.tableCount() < 3);
            boolean ok = true;
            for (int i = 0; i < 300; i++) ok &= (i % 2 == 0) ? db.get("k" + i) == null : "round4".equals(db.get("k" + i));
            check("compaction keeps newest values and deletes", ok);
        }
        long sstFiles;
        try (var s = Files.list(d)) { sstFiles = s.filter(p -> p.toString().endsWith(".sst")).count(); }
        String manifest = Files.readString(d.resolve("MANIFEST"));
        check("old files are removed from disk", sstFiles == manifest.lines().filter(l -> !l.isBlank()).count());
    }

    static void scan() throws Exception {
        try (DB db = DB.open(tmp(), tiny())) {
            for (int i = 0; i < 300; i++) db.put(String.format("k%03d", i), "v" + i);
            db.delete("k010");
            db.put("k011", "changed");
            List<Entry> r = db.scan("k008", "k014", 100);
            StringBuilder sb = new StringBuilder();
            for (Entry e : r) sb.append(e.key()).append(' ');
            check("scan is ordered, hides deleted, respects range", sb.toString().trim().equals("k008 k009 k011 k012 k013"));
            check("scan shows the newest value", r.get(2).value().equals("changed"));
            check("scan limit", db.scan(null, null, 7).size() == 7 && db.scan("k298", null, 100).size() == 2);
        }
    }

    /** Simulates a crash: the database is never closed, a new one opens the same folder. */
    static void crashRecovery() throws Exception {
        Path d = tmp();
        DB db = DB.open(d, new DB.Options(1 << 20, 4, false, true)); // big memory table: nothing flushed yet
        for (int i = 0; i < 100; i++) db.put("k" + i, "v" + i);
        db.delete("k5");
        // no close(): memory table is lost, only the log remains
        Files.write(d.resolve("999999.sst"), new byte[] {1, 2, 3});          // junk from a crashed flush
        Files.write(d.resolve("MANIFEST.tmp"), new byte[] {1});               // junk from a crashed manifest write
        Files.write(d.resolve("wal.log"), new byte[] {0, 0, 0, 99}, java.nio.file.StandardOpenOption.APPEND); // torn record
        try (DB back = DB.open(d, tiny())) {
            boolean ok = true;
            for (int i = 0; i < 100; i++) if (i != 5) ok &= ("v" + i).equals(back.get("k" + i));
            check("recovers writes from the log after a crash", ok && back.get("k5") == null);
            check("junk files from a crash are removed", !Files.exists(d.resolve("999999.sst")) && !Files.exists(d.resolve("MANIFEST.tmp")));
            back.put("after", "crash");
        }
        try (DB again = DB.open(d, tiny())) {
            check("writes after recovery are kept (torn tail was cut)", "crash".equals(again.get("after")) && "v99".equals(again.get("k99")));
        }
    }

    /** 30,000 random operations. After each step, the database must agree with a plain TreeMap. */
    static void randomVsModel() throws Exception {
        Path d = tmp();
        TreeMap<String, String> model = new TreeMap<>();
        Random r = new Random(7);
        DB db = DB.open(d, tiny());
        int mismatch = 0, scanMismatch = 0;
        for (int step = 0; step < 30_000; step++) {
            String k = String.format("k%04d", r.nextInt(800));
            int op = r.nextInt(100);
            if (op < 55) { String v = "v" + step; db.put(k, v); model.put(k, v); }
            else if (op < 70) { db.delete(k); model.remove(k); }
            else if (op < 95) { if (!java.util.Objects.equals(db.get(k), model.get(k))) mismatch++; }
            else if (op < 98) {
                String from = String.format("k%04d", r.nextInt(800));
                String to = String.format("k%04d", r.nextInt(800));
                if (from.compareTo(to) > 0) { String t = from; from = to; to = t; }
                List<Entry> got = db.scan(from, to, 50);
                List<String> want = new ArrayList<>();
                for (Map.Entry<String, String> e : model.subMap(from, to).entrySet()) { if (want.size() < 50) want.add(e.getKey() + "=" + e.getValue()); }
                List<String> have = new ArrayList<>();
                for (Entry e : got) have.add(e.key() + "=" + e.value());
                if (!want.equals(have)) scanMismatch++;
            } else {
                db.close(); // sometimes close and reopen in the middle
                db = DB.open(d, tiny());
            }
        }
        boolean finalOk = true;
        for (int i = 0; i < 800; i++) { String k = String.format("k%04d", i); finalOk &= java.util.Objects.equals(db.get(k), model.get(k)); }
        db.waitForCompaction();
        for (int i = 0; i < 800; i++) { String k = String.format("k%04d", i); finalOk &= java.util.Objects.equals(db.get(k), model.get(k)); }
        check("30,000 random operations match a TreeMap (get mismatches " + mismatch + ", scan mismatches " + scanMismatch + ")",
                mismatch == 0 && scanMismatch == 0 && finalOk);
        db.close();
    }
}
