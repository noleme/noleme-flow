package com.noleme.flow.impl.parallel.scheduler;

import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.stream.progress.RelatedItem;
import com.noleme.flow.internal.watch.Watch;

import java.time.Instant;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedSet;
import java.util.Set;

/**
 * The streams of a run, and which of them something happened to. One that an item starts goes with that item, so its state
 * doesn't grow with a stream.
 */
final class Streams
{
    private final Topology topology;
    private final int batch;
    private final Watch watch;
    private final Map<StreamKey, OpenStream> streams = new LinkedHashMap<>();
    /* Those to go on with, and the items that may only wait for other streams */
    private final SequencedSet<StreamKey> touched = new LinkedHashSet<>();
    private final Set<OpenItem> resting = new LinkedHashSet<>();

    /**
     * @param batch as {@link OpenStream} takes it
     */
    Streams(Topology topology, int batch, Watch watch)
    {
        this.batch = batch;
        this.watch = watch;
        this.topology = topology;
    }

    OpenStream open(StreamKey key)
    {
        var stream = new OpenStream(key, this.topology.maxParallelism(key.generator()), this.topology.foldsOf(key), this.batch, this.watch);
        if (this.streams.putIfAbsent(key, stream) != null)
            throw new IllegalStateException(key + " started twice");
        return stream;
    }

    OpenStream get(StreamKey key)
    {
        return this.streams.get(key);
    }

    /**
     * @return the item, which is open
     */
    OpenItem get(Scope.Item item)
    {
        return this.get(StreamKey.of(item)).item(item.index()).orElseThrow(() -> new IllegalStateException("item " + item + " isn't open"));
    }

    void forget(StreamKey key)
    {
        this.streams.remove(key);
    }

    /**
     * Something happened to the stream, from which more may follow.
     */
    void touch(StreamKey key)
    {
        this.touched.add(key);
    }

    boolean isAnyTouched()
    {
        return !this.touched.isEmpty();
    }

    OpenStream nextTouched()
    {
        var key = this.touched.removeFirst();
        return Optional.ofNullable(this.get(key)).orElseThrow(() -> new IllegalStateException(key + " was touched after its item closed"));
    }

    /**
     * An item has its time, or will never have one, which counts once every item before it is in the same case.
     */
    void tell(Slot slot, RelatedItem item, Optional<Instant> time)
    {
        var key = StreamKey.of(item.scope());
        this.get(key).tell(new OpenStream.Told(slot, item, time));
        this.touch(key);
    }

    /**
     * @return the item of the root scope that a slot runs in, itself or in a stream that the item starts, if some steps wait
     *         for other streams
     */
    Optional<OpenItem> rootItemOf(Slot slot)
    {
        if (!this.topology.hasWaits() || !(this.topology.waitsIn(slot) instanceof Scope.Item item))
            return Optional.empty();
        while (item.parent() instanceof Scope.Item parent)
            item = parent;
        return Optional.of(this.get(item));
    }

    /**
     * @return the outermost of the items a slot runs in that has no place, if there is one: the slot can't run
     */
    Optional<OpenItem> unplaced(Slot slot)
    {
        if (!this.topology.mayHoldItems())
            return Optional.empty();

        Optional<OpenItem> unplaced = Optional.empty();
        for (var scope = this.topology.waitsIn(slot); scope instanceof Scope.Item item; scope = item.parent())
        {
            var open = this.get(item);
            if (!open.isPlaced())
                unplaced = Optional.of(open);
        }
        return unplaced;
    }

    /**
     * The item may only wait for other streams from here on.
     */
    void mayRest(OpenItem item)
    {
        this.resting.add(item);
    }

    /**
     * Takes the place, and the turn, of each item that only waits for other streams.
     */
    void rest()
    {
        for (OpenItem item : this.resting)
        {
            if (item.isResting())
                this.get(StreamKey.of(item.scope())).leavePlace(item);
        }
        this.resting.clear();
    }

    Collection<OpenStream> all()
    {
        return this.streams.values();
    }

    boolean isAllClosed()
    {
        return this.streams.values().stream().allMatch(OpenStream::isClosed);
    }

    /**
     * @return the streams that aren't closed, with what they still wait for
     */
    List<String> unclosed()
    {
        return this.streams.values().stream()
            .filter(stream -> !stream.isClosed())
            .map(OpenStream::toString)
            .toList()
        ;
    }
}
