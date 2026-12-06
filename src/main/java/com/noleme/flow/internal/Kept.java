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
    /* By key, then in generation order */
    private final Map<Object, NavigableMap<Long, Entry>> byKey = new HashMap<>();
    /* When each can go. One that was replaced comes twice, and the first counts */
    private final Queue<Expiry> expiries = new PriorityQueue<>(Comparator.comparing(Expiry::time));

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
        this.byKey.computeIfAbsent(key, _ -> new TreeMap<>()).put(item.scope().index(), entry);
        this.expiries.add(new Expiry(time, entry));
        return entry;
    }

    /**
     * Keeps an item that is preferred to those generated before it, for which it is enough to be kept until every item
     * that isn't within the distance of this one has passed.
     */
    void addLatest(StreamGroup.Item item, Object key, Instant time)
    {
        var entry = this.add(item, key, time);
        var sameKey = this.byKey.get(key);
        Optional.ofNullable(sameKey.lowerEntry(item.scope().index())).ifPresent(before -> this.replace(before.getValue(), entry));
        Optional.ofNullable(sameKey.higherEntry(item.scope().index())).ifPresent(after -> this.replace(entry, after.getValue()));
    }

    /**
     * @return the entries with that key that are within the distance of that time, in generation order
     */
    List<Entry> within(Object key, Instant time)
    {
        var sameKey = this.byKey.get(key);
        if (sameKey == null)
            return List.of();
        return sameKey.values().stream()
            .filter(entry -> EventTime.areWithin(entry.time, time, this.distance))
            .toList()
        ;
    }

    /**
     * @return the entry generated last, among those with that key that are within the distance of that time
     */
    Optional<Entry> latest(Object key, Instant time)
    {
        var sameKey = this.byKey.get(key);
        if (sameKey == null)
            return Optional.empty();
        return sameKey.descendingMap().values().stream()
            .filter(entry -> EventTime.areWithin(entry.time, time, this.distance))
            .findFirst()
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
        while (!this.expiries.isEmpty() && EventTime.isPast(watermark, this.expiries.peek().time(), this.distance))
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

    /**
     * An item to come that is within the distance of {@code older}, but not of {@code newer}, comes before the latter's.
     */
    private void replace(Entry older, Entry newer)
    {
        if (!newer.time.isBefore(older.time))
            this.expiries.add(new Expiry(EventTime.minus(EventTime.minus(newer.time, this.distance), this.distance), older));
    }

    private boolean remove(Entry entry)
    {
        long index = entry.item.scope().index();
        var sameKey = this.byKey.get(entry.key);
        if (sameKey == null || sameKey.remove(index) == null)
            return false;
        if (sameKey.isEmpty())
            this.byKey.remove(entry.key);
        return true;
    }

    /**
     * An item can go once the other stream is past this time by more than the distance.
     */
    private record Expiry(Instant time, Entry entry) {}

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
    }
}
