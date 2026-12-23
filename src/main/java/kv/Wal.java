package kv;

import java.io.Closeable;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32;

/**
 * Write-ahead log. Every change is appended here BEFORE it is applied in memory.
 * After a crash the log is replayed to rebuild the memory table.
 *
 * Record: int payloadLen, int crc32, payload.  payload: byte flag, int keyLen, key, [int valLen, value]
 * A half-written record at the end (the crash) fails the length or crc check and is dropped.
 */
final class Wal implements Closeable {
    private final FileOutputStream out;
    private final boolean sync;

    Wal(Path file, boolean sync) throws IOException {
        this.out = new FileOutputStream(file.toFile(), true);
        this.sync = sync;
    }

    /** One write() call per record, no user-space buffer, so data reaches the OS before append() returns. */
    synchronized void append(String key, String value) throws IOException {
        byte[] k = key.getBytes(StandardCharsets.UTF_8);
        byte[] v = value == null ? null : value.getBytes(StandardCharsets.UTF_8);
        int payload = 1 + 4 + k.length + (v == null ? 0 : 4 + v.length);
        ByteBuffer b = ByteBuffer.allocate(8 + payload);
        b.putInt(payload).putInt(0);
        b.put((byte) (v == null ? 0 : 1)).putInt(k.length).put(k);
        if (v != null) b.putInt(v.length).put(v);
        CRC32 crc = new CRC32();
        crc.update(b.array(), 8, payload);
        b.putInt(4, (int) crc.getValue());
        out.write(b.array());
        if (sync) out.getFD().sync(); // survives power loss too, but is much slower
    }

    @Override public void close() throws IOException { out.close(); }

    /** Result of reading a log: the entries, and how many bytes were good. */
    record Replay(List<Entry> entries, long goodBytes) {}

    static Replay replay(Path file) throws IOException {
        List<Entry> list = new ArrayList<>();
        if (!Files.exists(file)) return new Replay(list, 0);
        ByteBuffer b = ByteBuffer.wrap(Files.readAllBytes(file));
        long good = 0;
        while (b.remaining() >= 8) {
            int start = b.position();
            int len = b.getInt();
            int crc = b.getInt();
            if (len < 5 || len > b.remaining()) break;
            CRC32 c = new CRC32();
            c.update(b.array(), b.position(), len);
            if ((int) c.getValue() != crc) break;
            byte flag = b.get();
            byte[] k = new byte[b.getInt()];
            b.get(k);
            String value = null;
            if (flag == 1) {
                byte[] v = new byte[b.getInt()];
                b.get(v);
                value = new String(v, StandardCharsets.UTF_8);
            }
            list.add(new Entry(new String(k, StandardCharsets.UTF_8), value));
            good = b.position();
            if (b.position() != start + 8 + len) break; // malformed
        }
        return new Replay(list, good);
    }
}
