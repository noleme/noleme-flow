package com.noleme.flow.internal.stream.window;

import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.EventTime;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.stream.progress.Changes;
import com.noleme.flow.internal.stream.progress.RelatedItem;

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
 * What a window keeps of one of the streams it relates: its items by key, for as long as an item of the other stream may
 * need them.
 */
final class Kept
{
    private final Step.Side steps;
    /* Around the time of an item it keeps, where those of the other stream that may need it are */
    private final Step.Span span;
    /* By key, then by time */
    private final Map<Object, NavigableMap<Rank, Entry>> byKey = new HashMap<>();
    /* When each can go. One that was replaced comes twice, and the first counts */
    private final Queue<Expiry> expiries = new PriorityQueue<>(Comparator.comparing(Expiry::last));
    private final Changes changes;

    /**
     * @param steps those of the stream whose items it keeps
     * @param span where the items that may need one it keeps are, around that one's time
     */
    Kept(Step.Side steps, Step.Span span, Changes changes)
    {
        this.steps = steps;
        this.span = span;
        this.changes = changes;
    }

    /**
     * @return what is kept of the item
     */
    Entry add(RelatedItem item, Object key)
    {
        var entry = new Entry(item, key);
        this.byKey.computeIfAbsent(key, _ -> new TreeMap<>()).put(entry.rank(), entry);
        /* One that is needed for ever would leave its expiry behind once replaced */
        var last = EventTime.plus(item.time(), this.span.after());
        if (last.isBefore(EventTime.COMPLETE))
            this.expiries.add(new Expiry(last, entry));
        return entry;
    }

    /**
     * Keeps an item that is preferred to those before it, which are kept for as long as an item too early to need this one
     * may come.
     */
    void addLatest(RelatedItem item, Object key)
    {
        var entry = this.add(item, key);
        var sameKey = this.byKey.get(key);
        Optional.ofNullable(sameKey.lowerEntry(entry.rank())).ifPresent(before -> this.replace(before.getValue(), entry));
        Optional.ofNullable(sameKey.higherEntry(entry.rank())).ifPresent(after -> this.replace(entry, after.getValue()));
    }

    /**
     * @param item one of the other stream
     * @return the entries with that key that it needs, in order of time, then in generation order
     */
    List<Entry> neededBy(RelatedItem item, Object key)
    {
        var sameKey = this.byKey.get(key);
        if (sameKey == null)
            return List.of();
        return List.copyOf(sameKey.subMap(new Rank(this.firstNeededAt(item.time()), 0), true, Rank.lastAt(this.lastNeededAt(item.time())), true).values());
    }

    /**
     * @param item one of the other stream
     * @return the last entry with that key that it needs, if there is one. Among those of one time, the last is the one
     *         generated last
     */
    Optional<Entry> latestNeededBy(RelatedItem item, Object key)
    {
        var sameKey = this.byKey.get(key);
        if (sameKey == null)
            return Optional.empty();
        return Optional.ofNullable(sameKey.floorEntry(Rank.lastAt(this.lastNeededAt(item.time()))))
            .map(Map.Entry::getValue)
            .filter(entry -> !entry.item.time().isBefore(this.firstNeededAt(item.time())))
        ;
    }

    /**
     * Lets go of what no item to come can need.
     *
     * @param watermark how far the other stream is
     * @param isMatched whether an item that goes without having matched is told
     * @return whether there was anything
     */
    boolean expire(Instant watermark, boolean isMatched)
    {
        var expired = watermark.equals(EventTime.COMPLETE) ? this.clear() : this.expired(watermark);
        for (var entry : expired)
        {
            if (isMatched && !entry.matched)
                this.changes.unmatched(entry.item, this.steps.key());
            this.changes.release(this.slot(entry.item), this.steps.key(), true);
        }
        return !expired.isEmpty();
    }

    /**
     * Lets go of everything.
     *
     * @param isDone whether nothing more was to come of it, or it's cut short
     * @return whether there was anything
     */
    boolean release(boolean isDone)
    {
        var entries = this.clear();
        entries.forEach(entry -> this.changes.release(this.slot(entry.item), this.steps.key(), isDone));
        return !entries.isEmpty();
    }

    /**
     * @return the slot of the value it keeps of an item
     */
    Slot slot(RelatedItem item)
    {
        return new Slot(this.steps.value(), item.scope());
    }

    private List<Entry> expired(Instant watermark)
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

    private List<Entry> clear()
    {
        var all = this.byKey.values().stream()
            .flatMap(sameKey -> sameKey.values().stream())
            .toList()
        ;
        this.byKey.clear();
        this.expiries.clear();
        return all;
    }

    boolean isEmpty()
    {
        return this.byKey.isEmpty();
    }

    /**
     * @return how many entries are to expire, those that were replaced and can't go yet included
     */
    int pending()
    {
        return this.expiries.size();
    }

    private Instant firstNeededAt(Instant time)
    {
        return EventTime.minus(time, this.span.after());
    }

    private Instant lastNeededAt(Instant time)
    {
        return EventTime.plus(time, this.span.before());
    }

    private void replace(Entry older, Entry newer)
    {
        this.expiries.add(new Expiry(EventTime.minus(EventTime.minus(newer.item.time(), this.span.before()), Duration.ofNanos(1)), older));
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
        final RelatedItem item;
        final Object key;
        /* It related to an item of the other stream at least once */
        boolean matched;

        private Entry(RelatedItem item, Object key)
        {
            this.item = item;
            this.key = key;
        }

        private Rank rank()
        {
            return new Rank(this.item.time(), this.item.index());
        }
    }
}
