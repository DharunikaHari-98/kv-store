package kv;

import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.FilterOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

/**
 * Sorted, never-changed file on disk.
 *
 * Layout:  [entries...][sparse index][bloom filter][trailer]
 * entry:   int keyLen, key, byte flag (1 = value, 0 = deleted), and for a value: int valueLen, value
 * index:   every 16th key with its file offset. A lookup jumps to the nearest block and scans at most 16 entries.
 * trailer: long indexPos, long bloomPos, long entryCount, int magic
 */
final class SSTable {
    static final int MAGIC = 0x4C534D31;
    static final int INDEX_EVERY = 16;
    private static final int TRAILER = 8 + 8 + 8 + 4;

    private static final class CountingOut extends FilterOutputStream {
        long n;
        CountingOut(OutputStream o) { super(o); }
        @Override public void write(int b) throws IOException { out.write(b); n++; }
        @Override public void write(byte[] b, int off, int len) throws IOException { out.write(b, off, len); n += len; }
    }

    final Path path;
    final long count;
    final long fileSize;
    private final MappedByteBuffer buf;
    private final String[] idxKeys;
    private final long[] idxOffs;
    private final Bloom bloom;
    private final long dataEnd;

    private SSTable(Path path, MappedByteBuffer buf, String[] idxKeys, long[] idxOffs, Bloom bloom, long dataEnd, long count, long size) {
        this.path = path;
        this.buf = buf;
        this.idxKeys = idxKeys;
        this.idxOffs = idxOffs;
        this.bloom = bloom;
        this.dataEnd = dataEnd;
        this.count = count;
        this.fileSize = size;
    }

    /**
     * Writes entries (already sorted) to a new file, then renames it into place.
     * @param dropTombstones true only when no older file can hold the deleted key.
     */
    static SSTable write(Path finalPath, Iterator<Entry> it, long expectedKeys, boolean dropTombstones) throws IOException {
        Path tmp = finalPath.resolveSibling(finalPath.getFileName() + ".tmp");
        Bloom bloom = new Bloom(expectedKeys);
        List<String> ik = new ArrayList<>();
        List<Long> io = new ArrayList<>();
        long count = 0;
        try (FileOutputStream fos = new FileOutputStream(tmp.toFile())) {
            CountingOut cos = new CountingOut(new BufferedOutputStream(fos, 1 << 16));
            DataOutputStream out = new DataOutputStream(cos);
            while (it.hasNext()) {
                Entry e = it.next();
                if (e.isTombstone() && dropTombstones) continue;
                if (count % INDEX_EVERY == 0) { ik.add(e.key()); io.add(cos.n); }
                byte[] k = e.key().getBytes(StandardCharsets.UTF_8);
                bloom.add(k);
                out.writeInt(k.length);
                out.write(k);
                if (e.isTombstone()) {
                    out.writeByte(0);
                } else {
                    byte[] v = e.value().getBytes(StandardCharsets.UTF_8);
                    out.writeByte(1);
                    out.writeInt(v.length);
                    out.write(v);
                }
                count++;
            }
            long indexPos = cos.n;
            out.writeInt(ik.size());
            for (int i = 0; i < ik.size(); i++) {
                byte[] k = ik.get(i).getBytes(StandardCharsets.UTF_8);
                out.writeInt(k.length);
                out.write(k);
                out.writeLong(io.get(i));
            }
            long bloomPos = cos.n;
            bloom.write(out);
            out.writeLong(indexPos);
            out.writeLong(bloomPos);
            out.writeLong(count);
            out.writeInt(MAGIC);
            out.flush();
            fos.getFD().sync(); // the file must be on disk before it is named as a real table
        }
        Files.move(tmp, finalPath, StandardCopyOption.ATOMIC_MOVE);
        return open(finalPath);
    }

    static SSTable open(Path path) throws IOException {
        try (FileChannel ch = FileChannel.open(path, StandardOpenOption.READ)) {
            long size = ch.size();
            if (size < TRAILER) throw new IOException("table too small: " + path);
            MappedByteBuffer buf = ch.map(FileChannel.MapMode.READ_ONLY, 0, size);
            long tp = size - TRAILER;
            long indexPos = buf.getLong((int) tp), bloomPos = buf.getLong((int) tp + 8), count = buf.getLong((int) tp + 16);
            if (buf.getInt((int) tp + 24) != MAGIC) throw new IOException("bad table magic: " + path);
            byte[] meta = new byte[(int) (tp - indexPos)];
            buf.get((int) indexPos, meta);
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(meta));
            int n = in.readInt();
            String[] keys = new String[n];
            long[] offs = new long[n];
            for (int i = 0; i < n; i++) {
                byte[] k = new byte[in.readInt()];
                in.readFully(k);
                keys[i] = new String(k, StandardCharsets.UTF_8);
                offs[i] = in.readLong();
            }
            Bloom bloom = Bloom.read(in);
            return new SSTable(path, buf, keys, offs, bloom, indexPos, count, size);
        }
    }

    /** Reads the entry at pos. pos[0] moves to the next entry. */
    private Entry readAt(long[] pos) {
        int p = (int) pos[0];
        byte[] k = new byte[buf.getInt(p)];
        p += 4;
        buf.get(p, k);
        p += k.length;
        byte flag = buf.get(p++);
        String value = null;
        if (flag == 1) {
            byte[] v = new byte[buf.getInt(p)];
            p += 4;
            buf.get(p, v);
            p += v.length;
            value = new String(v, StandardCharsets.UTF_8);
        }
        pos[0] = p;
        return new Entry(new String(k, StandardCharsets.UTF_8), value);
    }

    /** Last index slot whose key is at or before the given key. -1 if the key sorts before the first key. */
    private int floorSlot(String key) {
        int i = Arrays.binarySearch(idxKeys, key);
        return i >= 0 ? i : -i - 2;
    }

    /**
     * @return the entry for this key, or null if this table says nothing about it.
     *         An entry with a null value means "deleted here".
     */
    Entry get(String key, boolean useBloom, DB.Counters counters) {
        if (useBloom && !bloom.mightContain(key.getBytes(StandardCharsets.UTF_8))) {
            counters.bloomSkips.incrementAndGet();
            return null;
        }
        counters.tableReads.incrementAndGet();
        int slot = floorSlot(key);
        if (slot < 0) return null;
        long[] pos = {idxOffs[slot]};
        while (pos[0] < dataEnd) {
            Entry e = readAt(pos);
            int c = e.key().compareTo(key);
            if (c == 0) return e;
            if (c > 0) return null;
        }
        return null;
    }

    /** Entries with key >= from, in order. */
    Iterator<Entry> iterator(String from) {
        int slot = from == null ? 0 : Math.max(0, floorSlot(from));
        long[] pos = {idxKeys.length == 0 ? dataEnd : idxOffs[slot]};
        return new Iterator<>() {
            Entry next = advance();

            private Entry advance() {
                while (pos[0] < dataEnd) {
                    Entry e = readAt(pos);
                    if (from == null || e.key().compareTo(from) >= 0) return e;
                }
                return null;
            }

            @Override public boolean hasNext() { return next != null; }

            @Override public Entry next() {
                if (next == null) throw new NoSuchElementException();
                Entry r = next;
                next = advance();
                return r;
            }
        };
    }
}
