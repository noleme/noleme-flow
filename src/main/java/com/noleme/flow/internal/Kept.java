package com.noleme.flow.internal;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.TreeMap;

/**
 * The items of one stream that a window keeps, by key, for as long as an item of the other stream may need them.
 */
final class Kept
{
    private final Duration distance;
    /* By key, then by time */
    private final Map<Object, NavigableMap<Rank, Entry>> byKey = new HashMap<>();
    /* When each can go. One that was replaced comes twice, and the first counts */
    private final Queue<Expiry> expiries = new PriorityQueue<>(Comparator.comparing(Expiry::last));

    /**
     * @param distance how far apart the times of two items that relate may be
     */
    Kept(Duration distance)
    {
        this.distance = distance;
    }

    /**
     * @return what is kept of the item
     */
    Entry add(StreamGroup.Item item, Object key, Instant time)
    {
        var entry = new Entry(item, key, time);
        this.byKey.computeIfAbsent(key, _ -> new TreeMap<>()).put(entry.rank(), entry);
        this.expiries.add(new Expiry(EventTime.plus(time, this.distance), entry));
        return entry;
    }

    /**
     * Keeps an item that is preferred to those before it, which are kept for as long as an item with a time before this
     * one's may come.
     */
    void addLatest(StreamGroup.Item item, Object key, Instant time)
    {
        var entry = this.add(item, key, time);
        var sameKey = this.byKey.get(key);
        Optional.ofNullable(sameKey.lowerEntry(entry.rank())).ifPresent(before -> this.replace(before.getValue(), entry));
        Optional.ofNullable(sameKey.higherEntry(entry.rank())).ifPresent(after -> this.replace(entry, after.getValue()));
    }

    /**
     * @return the entries with that key that are within the distance of that time, in generation order
     */
    List<Entry> within(Object key, Instant time)
    {
        var sameKey = this.byKey.get(key);
        if (sameKey == null)
            return List.of();
        return sameKey.subMap(new Rank(EventTime.minus(time, this.distance), 0), true, Rank.lastAt(EventTime.plus(time, this.distance)), true).values().stream()
            .sorted(Comparator.comparing(entry -> entry.item.scope().index()))
            .toList()
        ;
    }

    /**
     * @return the last entry with that key at that time or before it, if it's within the distance. Among those of one time,
     *         the last is the one generated last
     */
    Optional<Entry> latest(Object key, Instant time)
    {
        var sameKey = this.byKey.get(key);
        if (sameKey == null)
            return Optional.empty();
        return Optional.ofNullable(sameKey.floorEntry(Rank.lastAt(time)))
            .map(Map.Entry::getValue)
            .filter(entry -> !entry.time.isBefore(EventTime.minus(time, this.distance)))
        ;
    }

    /**
     * Stops keeping what no item to come can need.
     *
     * @param watermark how far the other stream is
     */
    List<Entry> expire(Instant watermark)
    {
        List<Entry> expired = new ArrayList<>();
        while (!this.expiries.isEmpty() && EventTime.isPast(watermark, this.expiries.peek().last(), Duration.ZERO))
        {
            var entry = this.expiries.poll().entry();
            if (this.remove(entry))
                expired.add(entry);
        }
        return expired;
    }

    /**
     * Stops keeping anything.
     */
    List<Entry> clear()
    {
        return this.expire(EventTime.COMPLETE);
    }

    boolean isEmpty()
    {
        return this.byKey.isEmpty();
    }

    private void replace(Entry older, Entry newer)
    {
        this.expiries.add(new Expiry(EventTime.minus(newer.time, Duration.ofNanos(1)), older));
    }

    private boolean remove(Entry entry)
    {
        var sameKey = this.byKey.get(entry.key);
        if (sameKey == null || sameKey.remove(entry.rank()) == null)
            return false;
        if (sameKey.isEmpty())
            this.byKey.remove(entry.key);
        return true;
    }

    /**
     * @param last the time of the last item that may need the entry: it can go once the other stream is past it
     */
    private record Expiry(Instant last, Entry entry) {}

    /**
     * Where an item is among those of its key: by time, then in generation order.
     */
    private record Rank(Instant time, long index) implements Comparable<Rank>
    {
        static Rank lastAt(Instant time)
        {
            return new Rank(time, Long.MAX_VALUE);
        }

        @Override
        public int compareTo(Rank other)
        {
            int byTime = this.time.compareTo(other.time);
            return byTime != 0 ? byTime : Long.compare(this.index, other.index);
        }
    }

    static final class Entry
    {
        final StreamGroup.Item item;
        final Object key;
        final Instant time;
        /* It related to an item of the other stream at least once */
        boolean matched;

        private Entry(StreamGroup.Item item, Object key, Instant time)
        {
            this.item = item;
            this.key = key;
            this.time = time;
        }

        private Rank rank()
        {
            return new Rank(this.time, this.item.scope().index());
        }
    }
}
