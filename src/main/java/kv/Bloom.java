package kv;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/**
 * Bloom filter: answers "surely not here" or "maybe here".
 * It never says "not here" for a key that was added. About 1% of absent keys get a false "maybe" at 10 bits per key.
 */
final class Bloom {
    private static final int K = 7;
    private final long[] bits;
    private final int m;

    Bloom(long expectedKeys) {
        this.m = (int) Math.max(64, Math.min(Integer.MAX_VALUE / 2, expectedKeys * 10));
        this.bits = new long[(m + 63) / 64];
    }

    private Bloom(int m, long[] bits) {
        this.m = m;
        this.bits = bits;
    }

    private static int hash(byte[] b, int seed) {
        int h = seed;
        for (byte x : b) h = (h ^ (x & 0xFF)) * 16777619;
        h ^= h >>> 16;
        h *= 0x85ebca6b;
        h ^= h >>> 13;
        h *= 0xc2b2ae35;
        h ^= h >>> 16;
        return h;
    }

    void add(byte[] key) {
        int h1 = hash(key, 0x9747b28c), h2 = hash(key, 0x1b873593) | 1;
        for (int i = 0; i < K; i++) {
            int idx = ((h1 + i * h2) & 0x7fffffff) % m;
            bits[idx >>> 6] |= 1L << (idx & 63);
        }
    }

    boolean mightContain(byte[] key) {
        int h1 = hash(key, 0x9747b28c), h2 = hash(key, 0x1b873593) | 1;
        for (int i = 0; i < K; i++) {
            int idx = ((h1 + i * h2) & 0x7fffffff) % m;
            if ((bits[idx >>> 6] & (1L << (idx & 63))) == 0) return false;
        }
        return true;
    }

    void write(DataOutput out) throws IOException {
        out.writeInt(m);
        out.writeInt(bits.length);
        for (long l : bits) out.writeLong(l);
    }

    static Bloom read(DataInput in) throws IOException {
        int m = in.readInt();
        long[] bits = new long[in.readInt()];
        for (int i = 0; i < bits.length; i++) bits[i] = in.readLong();
        return new Bloom(m, bits);
    }
}
