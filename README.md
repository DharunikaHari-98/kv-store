# KV Store

A key-value database written from scratch in Java 21. No libraries.
It is an **LSM tree**, the design behind LevelDB, RocksDB and Bigtable.

```
 put(k,v) --> [ log file (WAL) ]  then  [ memory table (sorted) ]
                                              | full (8 MB)
                                              v
 get(k) <-- memory table, then files newest to oldest:  [ file ][ file ][ file ]...
                                  each file has a Bloom filter: "surely not here" skips it
 background thread: merge all files into one, drop old values and deleted keys
```

## What it does
| Feature | How |
|---|---|
| Nothing lost on a crash | Every write goes to the **log** first. On start the log is replayed. A half-written last record is detected (length + CRC32) and cut. |
| Fast writes | Writes only append to the log and insert in memory. Files are written in one sorted pass. |
| Fast "not found" | **Bloom filter** per file (10 bits per key, about 0.8% false positives) |
| Small lookups | Each file has a sparse index (every 16th key). A lookup scans at most 16 entries. |
| Compaction | Background thread merges files. Newer values win. Deleted keys (tombstones) are dropped. |
| Safe file swaps | Files are written as `.tmp`, synced, renamed. `MANIFEST` lists live files and is replaced atomically. Orphan files from a crash are deleted on start. |
| Range scan | `scan(from, to, limit)`: a k-way merge of memory and all files |
| API | Java class `DB`, plus HTTP: `PUT/GET/DELETE /kv/<key>`, `/scan`, `/stats` |

## Run
Needs Java 17+ (tested on 21).
```bash
bash ./build.sh                 # compile + 30 tests
bash ./scripts/crash-test.sh    # kill -9 crash test
java -cp out/kv-store.jar kv.Main bench /tmp/kvbench
java -jar out/kv-store.jar serve ./data      # http://127.0.0.1:8100

curl -XPUT localhost:8100/kv/city -d 'Chennai'
curl localhost:8100/kv/city
curl -XDELETE localhost:8100/kv/city
curl 'localhost:8100/scan?from=a&to=m&limit=10'
```

## Tests
- 30 checks: Bloom filter, table files, merge, log (torn and corrupt records), flush, compaction, reopen, scan, crash recovery.
- **Random test**: 30,000 random put/delete/get/scan operations, with random close and reopen, checked against a plain `TreeMap`. 0 differences.
- **Crash test** (`scripts/crash-test.sh`): a writer saves numbered keys and prints each number after the write returns.
  The script stops it with `kill -9` at a random time, reopens the database, and checks every acknowledged key.

## Measured results
MacBook (Apple M4 Pro). 1,000,000 random keys (16 bytes) with 100-byte values, 8 MB memory table.

| Test | Result |
|---|---|
| Crash test, 5 rounds of `kill -9` | 0 lost. Rounds had 546,000 to 833,000 acknowledged writes each. |
| Write, random order | 349,702 puts/s (19 flushes, 3 compactions) |
| Read, key exists | 605,008 gets/s |
| Read, key missing, Bloom **on** | 1,962,843 gets/s. Only 6,368 of 200,000 lookups touched a file. |
| Read, key missing, Bloom **off** | 501,616 gets/s. All 800,000 file lookups happened. |

Bloom filters made missing-key reads about 3.9 times faster.

## Limits (honest)
- Writes are safe against a **process crash** (`kill -9`) because the log reaches the OS before `put` returns.
  A **power cut** can lose the last writes unless `syncWrites=true`. On macOS Java's `fsync` does not force the drive's own cache, so the fsync number printed by the bench is not a reliable measure.
- Compaction merges ALL files each time. This is simple, but it rewrites the whole database (high write amplification). Real systems use levels.
- Files are memory-mapped, so the benchmark data fits in the OS cache. Reads from a cold disk will be slower.
- One writer at a time (a single lock). Reads do not block.
- Keys and values are text. Max 1 MB per value over HTTP.
- Needs a POSIX system (deleting a file that is still memory-mapped fails on Windows).
- No snapshots, no transactions, no replication.
