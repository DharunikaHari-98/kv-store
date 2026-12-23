package kv;

import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.PriorityQueue;

/**
 * Merges sorted sources into one sorted stream.
 * When two sources hold the same key, the one listed first (the newer one) wins.
 * Deleted keys (tombstones) are removed from the output.
 */
final class MergeIterator implements Iterator<Entry> {
    private record Node(Entry e, int rank, Iterator<Entry> it) {}

    private final PriorityQueue<Node> pq = new PriorityQueue<>((a, b) -> {
        int c = a.e().key().compareTo(b.e().key());
        return c != 0 ? c : Integer.compare(a.rank(), b.rank());
    });
    private Entry next;

    /** @param sources newest first */
    MergeIterator(List<Iterator<Entry>> sources) {
        for (int i = 0; i < sources.size(); i++) push(sources.get(i), i);
        next = advance();
    }

    private void push(Iterator<Entry> it, int rank) {
        if (it.hasNext()) pq.add(new Node(it.next(), rank, it));
    }

    private Entry advance() {
        while (!pq.isEmpty()) {
            Node n = pq.poll();
            push(n.it(), n.rank());
            Entry cur = n.e();
            while (!pq.isEmpty() && pq.peek().e().key().equals(cur.key())) { // older copies of the same key
                Node d = pq.poll();
                push(d.it(), d.rank());
            }
            if (!cur.isTombstone()) return cur;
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
}
