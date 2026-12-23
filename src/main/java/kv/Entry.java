package kv;

/** One key and its value. A null value means "deleted" (a tombstone). */
public record Entry(String key, String value) {
    public boolean isTombstone() { return value == null; }
}
