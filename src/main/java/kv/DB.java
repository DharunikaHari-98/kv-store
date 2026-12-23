package kv;

import java.io.Closeable;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

/**
 * A small LSM-tree key-value database (the design behind LevelDB and Bigtable).
 *
 * Write: append to the log (WAL), then put in the in-memory sorted table.
 * When the memory table is full it becomes a sorted file on disk (SSTable) and the log starts over.
 * Read:  memory table first, then files from newest to oldest. A Bloom filter lets a file say "not here" cheaply.
 * Compaction: a background thread merges all files into one, and drops overwritten values and deleted keys.
 * MANIFEST lists the live files. Files that are not in it (left over from a crash) are deleted on start.
 */
public class DB implements Closeable {
    public record Options(long memtableBytes, int compactAt, boolean syncWrites, boolean useBloom) {
        public static Options defaults() { return new Options(8L << 20, 6, false, true); }
    }

    static final class Counters {
        final AtomicLong bloomSkips = new AtomicLong(), tableReads = new AtomicLong(),
                flushes = new AtomicLong(), compactions = new AtomicLong();
    }

    private static final String WAL = "wal.log", MANIFEST = "MANIFEST";

    private final Path dir;
    private final Options opt;
    final Counters counters = new Counters();
    private final Object writeLock = new Object();
    private final Object manifestLock = new Object();
    private final AtomicLong nextId = new AtomicLong();
    private final AtomicBoolean compacting = new AtomicBoolean();
    private final ExecutorService compactor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "kv-compactor");
        t.setDaemon(true);
        return t;
    });

    private volatile ConcurrentSkipListMap<String, Optional<String>> mem = new ConcurrentSkipListMap<>();
    private volatile List<SSTable> tables = List.of(); // newest first
    private volatile boolean closed;
    private long memBytes;
    private Wal wal;

    private DB(Path dir, Options opt) {
        this.dir = dir;
        this.opt = opt;
    }

    public static DB open(Path dir, Options opt) throws IOException {
        Files.createDirectories(dir);
        DB db = new DB(dir, opt);
        db.recover();
        return db;
    }

    private static String fileName(long id) { return String.format("%08d.sst", id); }

    private void recover() throws IOException {
        List<String> live = new ArrayList<>();
        Path mf = dir.resolve(MANIFEST);
        if (Files.exists(mf)) for (String l : Files.readAllLines(mf)) if (!l.isBlank()) live.add(l.trim());
        long maxId = 0;
        try (Stream<Path> s = Files.list(dir)) {
            for (Path p : (Iterable<Path>) s::iterator) {
                String n = p.getFileName().toString();
                if (n.endsWith(".sst")) maxId = Math.max(maxId, Long.parseLong(n.substring(0, n.indexOf('.'))));
                boolean orphan = (n.endsWith(".sst") && !live.contains(n)) || n.endsWith(".tmp");
                if (orphan) Files.delete(p); // left over from a crash during flush or compaction
            }
        }
        nextId.set(maxId + 1);
        List<SSTable> list = new ArrayList<>();
        for (String n : live) list.add(SSTable.open(dir.resolve(n)));
        tables = List.copyOf(list);

        Path wp = dir.resolve(WAL);
        Wal.Replay r = Wal.replay(wp);
        if (Files.exists(wp) && Files.size(wp) > r.goodBytes()) { // torn last record from a crash
            try (FileChannel ch = FileChannel.open(wp, StandardOpenOption.WRITE)) { ch.truncate(r.goodBytes()); }
        }
        for (Entry e : r.entries()) {
            mem.put(e.key(), Optional.ofNullable(e.value()));
            memBytes += size(e.key(), e.value());
        }
        wal = new Wal(wp, opt.syncWrites());
        if (tables.size() >= opt.compactAt()) maybeCompact();
    }

    private static long size(String k, String v) { return k.length() + (v == null ? 0 : v.length()) + 48; }

    // ---------- writes ----------

    public void put(String key, String value) throws IOException { write(key, Objects.requireNonNull(value)); }

    public void delete(String key) throws IOException { write(key, null); }

    private void write(String key, String value) throws IOException {
        Objects.requireNonNull(key);
        synchronized (writeLock) {
            if (closed) throw new IOException("database is closed");
            wal.append(key, value);                       // 1. log first
            mem.put(key, Optional.ofNullable(value));     // 2. then memory
            memBytes += size(key, value);
            if (memBytes >= opt.memtableBytes()) flushLocked();
        }
    }

    /** Turns the memory table into a file. Caller holds writeLock. */
    private void flushLocked() throws IOException {
        if (mem.isEmpty()) return;
        long id = nextId.getAndIncrement();
        SSTable t = SSTable.write(dir.resolve(fileName(id)), memIterator(mem, null), mem.size(), false);
        synchronized (manifestLock) {
            List<SSTable> nl = new ArrayList<>();
            nl.add(t);
            nl.addAll(tables);
            writeManifest(nl);
            tables = List.copyOf(nl); // the file is visible BEFORE the memory table is dropped, so readers never miss data
        }
        mem = new ConcurrentSkipListMap<>();
        memBytes = 0;
        wal.close();
        Files.deleteIfExists(dir.resolve(WAL)); // if we crash before this line, replaying it again is harmless
        wal = new Wal(dir.resolve(WAL), opt.syncWrites());
        counters.flushes.incrementAndGet();
        if (tables.size() >= opt.compactAt()) maybeCompact();
    }

    private void writeManifest(List<SSTable> list) throws IOException {
        Path tmp = dir.resolve(MANIFEST + ".tmp");
        StringBuilder sb = new StringBuilder();
        for (SSTable t : list) sb.append(t.path.getFileName()).append('\n');
        try (FileOutputStream f = new FileOutputStream(tmp.toFile())) {
            f.write(sb.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
            f.getFD().sync();
        }
        Files.move(tmp, dir.resolve(MANIFEST), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    // ---------- compaction ----------

    private void maybeCompact() {
        if (closed) return;
        if (compacting.compareAndSet(false, true)) {
            try {
                compactor.submit(this::compact);
            } catch (RuntimeException e) {
                compacting.set(false);
            }
        }
    }

    /** Merges every file into one. Inputs are always the oldest files, so nothing older can hide under a deleted key. */
    private void compact() {
        try {
            List<SSTable> inputs = tables;
            if (inputs.size() < 2) return;
            long expected = 0;
            List<Iterator<Entry>> srcs = new ArrayList<>();
            for (SSTable t : inputs) { expected += t.count; srcs.add(t.iterator(null)); }
            SSTable out = SSTable.write(dir.resolve(fileName(nextId.getAndIncrement())), new MergeIterator(srcs), expected, false);
            synchronized (manifestLock) {
                List<SSTable> nl = new ArrayList<>();
                for (SSTable t : tables) if (!inputs.contains(t)) nl.add(t); // files flushed meanwhile stay in front
                if (out.count > 0) nl.add(out);
                writeManifest(nl);
                tables = List.copyOf(nl);
            }
            if (out.count == 0) Files.deleteIfExists(out.path);
            for (SSTable t : inputs) Files.deleteIfExists(t.path);
            counters.compactions.incrementAndGet();
        } catch (IOException e) {
            System.err.println("compaction failed: " + e);
        } finally {
            compacting.set(false);
            if (!closed && tables.size() >= opt.compactAt()) maybeCompact();
        }
    }

    // ---------- reads ----------

    /** @return the value, or null if the key is missing or deleted. */
    public String get(String key) {
        Optional<String> m = mem.get(key);
        if (m != null) return m.orElse(null);
        for (SSTable t : tables) {
            Entry e = t.get(key, opt.useBloom(), counters);
            if (e != null) return e.value();
        }
        return null;
    }

    /** Keys in [from, to) in order. Null from or to means no limit on that side. */
    public List<Entry> scan(String from, String to, int limit) {
        ConcurrentSkipListMap<String, Optional<String>> m = mem; // read memory first, then files (same order as get)
        List<SSTable> ts = tables;
        List<Iterator<Entry>> srcs = new ArrayList<>();
        srcs.add(memIterator(m, from));
        for (SSTable t : ts) srcs.add(t.iterator(from));
        MergeIterator it = new MergeIterator(srcs);
        List<Entry> out = new ArrayList<>();
        while (it.hasNext() && out.size() < limit) {
            Entry e = it.next();
            if (to != null && e.key().compareTo(to) >= 0) break;
            out.add(e);
        }
        return out;
    }

    private static Iterator<Entry> memIterator(ConcurrentSkipListMap<String, Optional<String>> m, String from) {
        Iterator<java.util.Map.Entry<String, Optional<String>>> it =
                (from == null ? m : m.tailMap(from, true)).entrySet().iterator();
        return new Iterator<>() {
            @Override public boolean hasNext() { return it.hasNext(); }
            @Override public Entry next() {
                java.util.Map.Entry<String, Optional<String>> e = it.next();
                return new Entry(e.getKey(), e.getValue().orElse(null));
            }
        };
    }

    // ---------- admin ----------

    public int tableCount() { return tables.size(); }

    /** Waits until no compaction is running or needed. For tests and benchmarks. */
    public void waitForCompaction() throws InterruptedException {
        for (int i = 0; i < 6000; i++) {
            if (!compacting.get() && tables.size() < opt.compactAt()) return;
            Thread.sleep(10);
        }
    }

    public String stats() {
        long bytes = 0, keys = 0;
        for (SSTable t : tables) { bytes += t.fileSize; keys += t.count; }
        return "{\"memEntries\":" + mem.size() + ",\"tables\":" + tables.size() + ",\"tableKeys\":" + keys
                + ",\"tableBytes\":" + bytes + ",\"flushes\":" + counters.flushes.get() + ",\"compactions\":" + counters.compactions.get()
                + ",\"bloomSkips\":" + counters.bloomSkips.get() + ",\"tableReads\":" + counters.tableReads.get() + "}";
    }

    public long bloomSkips() { return counters.bloomSkips.get(); }

    public long tableReads() { return counters.tableReads.get(); }

    @Override
    public void close() throws IOException {
        closed = true;
        compactor.shutdown();
        try { compactor.awaitTermination(60, TimeUnit.SECONDS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        synchronized (writeLock) { wal.close(); }
    }
}
