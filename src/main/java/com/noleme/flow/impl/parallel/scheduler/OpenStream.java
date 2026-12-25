package com.noleme.flow.impl.parallel.scheduler;

import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.stream.progress.Prefix;
import com.noleme.flow.internal.stream.progress.RelatedItem;
import com.noleme.flow.internal.watch.Watch;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedSet;

/**
 * The state of a stream: its open items, those to come, and whether more may.
 */
final class OpenStream
{
    private final StreamKey key;
    private final int maxParallelism;
    private final Watch watch;
    private final Map<Long, OpenItem> openItems = new LinkedHashMap<>();
    private final Lanes lanes = new Lanes();
    /* How many of those count against the cap, and those whose turn it is, that wait to do so */
    private int places;
    private final SequencedSet<OpenItem> returning = new LinkedHashSet<>();
    /* The items that come next, if they're made from those of other streams */
    private final Deque<Queued> queued = new ArrayDeque<>();
    /* By index, the times of items whose predecessors don't all have theirs, and the first index without one */
    private final Map<Long, Told> times = new HashMap<>();
    private long told;
    /* Which items are over, and the accumulators that take them one by one */
    private final Prefix over = new Prefix();
    private final List<Fold> folds;
    private final int batch;
    /* Slots that wait for the stream to close */
    private final List<Slot> waiters = new ArrayList<>();
    /* Activations that yielded an item: also the next activation's index */
    private long items;
    /* An activation was created, and hasn't ended: activations run one at a time */
    private boolean isActivated;
    /* The generator won't generate again */
    private boolean isExhausted;
    private boolean isStartingOver;
    /* Some of its slots were abandoned: what accumulates it is too, unless that's in the root scope */
    private boolean isAbandoned;
    /* It is over, and what it holds is being closed */
    private boolean isClosing;
    private boolean isClosed;

    /* shortcut: how many items may wait for their turn, per place. An option, once a flow needs another trade-off between a
       busy key that slows the others down, and memory */
    static final int WAITING_PER_PLACE = 16;

    /**
     * @param folds the slots of the accumulators that take its items one by one
     * @param batch how many items make it worth running one of those
     */
    OpenStream(StreamKey key, int maxParallelism, List<Slot> folds, int batch, Watch watch)
    {
        this.folds = folds.stream().map(Fold::new).toList();
        this.batch = batch;
        this.watch = watch;
        this.key = key;
        this.maxParallelism = maxParallelism;
    }

    /**
     * An item to be made from those of other streams, once it has a place.
     */
    record Queued(RelatedItem item, Command.Reads reads) {}

    /**
     * The time of an item, if it has one, and the slot that tells it.
     */
    record Told(Slot slot, RelatedItem item, Optional<Instant> time) {}

    StreamKey key()
    {
        return this.key;
    }

    /**
     * @return its next activation, or the one that hasn't ended
     */
    Slot activation()
    {
        return new Slot(this.key.generator(), new Scope.Item(this.key.parent(), this.key.generator(), this.items));
    }

    Slot activate()
    {
        this.isActivated = true;
        return this.activation();
    }

    void activationEnded()
    {
        this.isActivated = false;
    }

    /**
     * @return whether it has an activation that hasn't ended
     */
    boolean isActivated()
    {
        return this.isActivated;
    }

    /**
     * Its activation yielded an item, which takes the next index.
     */
    void yielded()
    {
        this.items++;
    }

    /**
     * @return how many items it had so far
     */
    long items()
    {
        return this.items;
    }

    /**
     * An outstanding activation counts as an item.
     */
    boolean hasPlace()
    {
        return this.places + (this.isActivated ? 1 : 0) < this.maxParallelism;
    }

    /**
     * @return whether it can have one more item: its lanes are full otherwise, or its places are, or an accumulator is behind.
     *         Only the items that are over in a row count for that one: it can't be waiting for this stream to go on
     */
    boolean canOpen()
    {
        return this.hasPlace()
            && this.lanes.waiting() < (long) this.maxParallelism * WAITING_PER_PLACE
            && this.folds.stream().allMatch(fold -> fold.waiting(this.over.length()) < this.mostWaiting())
        ;
    }

    private long mostWaiting()
    {
        return (long) this.batch + this.maxParallelism;
    }

    /**
     * Gives a batch to each accumulator that has enough items for it, and isn't adding others.
     *
     * @return the slots to run
     */
    List<Slot> giveBatches()
    {
        if (this.folds.isEmpty())
            return List.of();

        List<Slot> given = new ArrayList<>();
        for (Fold fold : this.folds)
        {
            long waiting = fold.waiting(this.over.length());
            if (fold.isAdding() || waiting < this.batch)
                continue;
            fold.give(fold.batch().to() + Math.min(waiting, this.mostWaiting()), false);
            given.add(fold.slot());
        }
        return given;
    }

    boolean isAdding()
    {
        return this.folds.stream().anyMatch(Fold::isAdding);
    }

    /**
     * An accumulator added its batch.
     */
    void added(Slot slot)
    {
        this.fold(slot).orElseThrow().added();
    }

    /**
     * @return what an accumulator reads: every item, unless it takes them one by one
     */
    Command.Reads accumulatedBy(Slot slot)
    {
        return this.fold(slot).<Command.Reads>map(Fold::batch).orElseGet(() -> new Command.Reads.Items(this.items));
    }

    private Optional<Fold> fold(Slot slot)
    {
        return this.folds.stream().filter(fold -> fold.slot().equals(slot)).findFirst();
    }

    OpenItem open(OpenItem item)
    {
        if (this.openItems.putIfAbsent(item.scope().index(), item) != null)
            throw new IllegalStateException("item " + item.scope() + " opened twice");
        this.watch.itemOpened(this.key.generator());
        if (this.lanes.enter(item))
            this.places++;
        else {
            item.leavePlace();
            this.watch.itemWaits(this.key.generator());
        }
        return item;
    }

    /**
     * Opens the first of the items that are made from those of other streams.
     */
    OpenItem openQueued(int unfinished)
    {
        var next = this.queued.remove();
        this.items = next.item().scope().index() + 1;
        return this.open(new OpenItem(next.item().scope(), next.item().lane(), Optional.of(next.item()), Optional.of(next.reads()), unfinished));
    }

    void close(OpenItem item)
    {
        if (this.openItems.remove(item.scope().index()) == null)
            throw new IllegalStateException("item " + item.scope() + " closes, but isn't open");
        this.leavePlace(item);
        this.over.add(item.scope().index());
        this.watch.itemGoesOn(this.key.generator());
        this.watch.itemClosed(this.key.generator());
    }

    /**
     * @return the item of that index, if it's open
     */
    Optional<OpenItem> item(long index)
    {
        return Optional.ofNullable(this.openItems.get(index));
    }

    void queue(Queued next)
    {
        this.queued.add(next);
    }

    boolean hasQueued()
    {
        return !this.queued.isEmpty();
    }

    /**
     * @return whether enough items already wait for a place: they get one without anything more being read
     */
    boolean isBacklogged()
    {
        return this.queued.size() >= this.maxParallelism;
    }

    /**
     * An item that is over, or only waits for other streams, gives its place back, and its turn.
     */
    void leavePlace(OpenItem item)
    {
        if (item.isPlaced())
        {
            item.leavePlace();
            this.places--;
            this.watch.itemWaits(this.key.generator());
        }
        else
            this.returning.remove(item);
        this.lanes.leave(item).ifPresent(this.returning::add);
    }

    /**
     * An item that has no place has something to run: it waits for one, once it's its turn.
     */
    void returns(OpenItem item)
    {
        if (this.lanes.enter(item))
            this.returning.add(item);
    }

    boolean hasReturning()
    {
        return !this.returning.isEmpty();
    }

    /**
     * Gives a place to the first of the items that wait for one.
     *
     * @return what it runs
     */
    List<Slot> placeReturning()
    {
        this.places++;
        this.watch.itemGoesOn(this.key.generator());
        return this.returning.removeFirst().takePlace();
    }

    void tell(Told time)
    {
        this.times.put(time.item().scope().index(), time);
    }

    /**
     * @return the time of the first item that wasn't given yet, once it's known
     */
    Optional<Told> nextTold()
    {
        var next = Optional.ofNullable(this.times.remove(this.told));
        if (next.isPresent())
            this.told++;
        return next;
    }

    /**
     * Nothing more is generated, even if it was about to start over.
     */
    void exhaust()
    {
        this.isExhausted = true;
        this.isStartingOver = false;
    }

    /**
     * Once it's done, it starts over instead of closing, unless something ended it while its generator was being called.
     */
    void startOver()
    {
        this.isStartingOver = !this.isExhausted;
        this.isExhausted = true;
    }

    boolean isStartingOver()
    {
        return this.isStartingOver;
    }

    void restarted()
    {
        this.isExhausted = false;
        this.isStartingOver = false;
    }

    boolean isExhausted()
    {
        return this.isExhausted;
    }

    void abandon()
    {
        this.isAbandoned = true;
    }

    boolean isAbandoned()
    {
        return this.isAbandoned;
    }

    /**
     * @return whether nothing is left to come of it
     */
    boolean isDone()
    {
        return this.isExhausted && this.openItems.isEmpty() && this.queued.isEmpty();
    }

    void await(Slot waiter)
    {
        this.waiters.add(waiter);
    }

    /**
     * What it holds is to be closed first.
     */
    void startClosing()
    {
        this.isClosing = true;
    }

    /**
     * @return the slots that wait for it to close
     */
    List<Slot> close()
    {
        if (this.isClosed)
            throw new IllegalStateException(this.key + " closes twice");
        this.isClosed = true;
        this.folds.forEach(fold -> fold.give(this.items, true));
        var slots = List.copyOf(this.waiters);
        this.waiters.clear();
        return slots;
    }

    boolean isClosed()
    {
        return this.isClosed;
    }

    /**
     * @return whether it closed, or only has to close what it holds
     */
    boolean isOver()
    {
        return this.isClosing || this.isClosed;
    }

    @Override
    public String toString()
    {
        return this.key + " is open, with " + this.openItems.size() + " open items, " + this.queued.size() + " to come from other streams" + (this.isExhausted ? "" : ", and more to generate");
    }
}
