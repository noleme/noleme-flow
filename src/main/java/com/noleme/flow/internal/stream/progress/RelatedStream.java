package com.noleme.flow.internal.stream.progress;

import com.noleme.flow.Watermarks;
import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.model.EventTime;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.stream.StreamGroup;
import com.noleme.flow.internal.watch.Watch;
import com.noleme.flow.listener.FlowEvent;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedSet;
import java.util.Set;
import java.util.function.Predicate;

/**
 * How far a stream of a {@link StreamGroup} is, and whether it goes on.
 */
public final class RelatedStream
{
    /**
     * A stream whose items look into this one.
     *
     * @param waits whether they wait for what they look for
     */
    private record Looker(Limit limit, boolean waits)
    {
        /**
         * @param watermark how far the stream they look into is
         * @return whether each item that came has all that it may look for
         */
        boolean hasEnough(Instant watermark)
        {
            return this.limit.isReached(EventTime.minus(watermark, this.limit.other().watermarks.orElseThrow().lateness()));
        }

        /**
         * What doesn't wait takes what has come by then: holding that back while nothing comes to look for it would only make
         * it older.
         */
        boolean isWaitedFor()
        {
            return this.waits || this.limit.other().quietSince.isEmpty();
        }
    }

    private final NodeId generator;
    /* Of a stream that is read, and has a time */
    private final Optional<Watermarks> watermarks;
    /* Only tells how long it has been quiet */
    private final InstantSource clock;
    private final StreamLog log;
    private final Watch watch;
    /* The streams whose items make its own, empty for a stream that is read */
    private final SequencedSet<RelatedStream> sources = new LinkedHashSet<>();
    /* If it has no life of its own, those that use it: it ends once none that has one can */
    private final List<RelatedStream> users = new ArrayList<>();
    private final List<Gate> gates = new ArrayList<>();
    /* Of its steps that wait for others */
    private final List<LaneOrder> orders = new ArrayList<>();
    private final List<Limit> limits = new ArrayList<>();
    /* The streams whose items look into it, and how many items it opened since it's further than those need */
    private final List<Looker> lookers = new ArrayList<>();
    private long ahead;
    /* One of its steps ends another stream */
    private boolean isSignal;

    private long items;
    /* How many have their time, or will never have one, in generation order */
    private long told;
    /* How many aren't closed, and how many of those have a step that waits for another stream */
    private long running;
    private long waiting;
    /* The items that haven't passed every gate, from the first of them on */
    private final Map<Long, RelatedItem> open = new HashMap<>();
    private long firstOpen;
    /* Up to its last item that has a time: once it's over, a gate that every item has passed says so */
    private Instant watermark = EventTime.NONE_YET;
    /* How far it can get in this run, if it's made from others that stopped, or that wait for some that did */
    private Instant farthest = EventTime.COMPLETE;
    /* Its generator is asked for an item: even if it's told to end meanwhile, it isn't over until that call is */
    private boolean isRead;
    /* No item is to come in this run */
    private boolean hasEnded;
    /* Nor in another: every window can close. Otherwise they stay open, and what isn't answered is left to that run */
    private boolean hasNoMore;
    /* Ended where it is: what waits in it doesn't need the streams it waits for to go on */
    private boolean isHalted;
    /* Because an item said so, rather than for lack of use: this goes for what is made from it too */
    private boolean isTold;
    /* If nothing with a time came of it the last time, since when, in wall-clock time */
    private Optional<Instant> quietSince = Optional.empty();
    /* How many items it had then: it isn't idle while one of them may still have a time */
    private long beforeQuiet;
    private boolean isIdle;

    /* How many items may be kept for those that will look into it: enough for streams that are read as they come, while the
       backlog of one that is read faster than the others would fill the memory.
       shortcut: the same for any size of items, until somebody needs an option */
    private static final int AHEAD_AT_MOST = 10_000;

    public RelatedStream(NodeId generator, Optional<Watermarks> watermarks, InstantSource clock, Watch watch)
    {
        this.watch = watch;
        this.generator = generator;
        this.watermarks = watermarks;
        this.clock = clock;
        this.log = new StreamLog(generator, clock);
    }

    public void madeFrom(RelatedStream source)
    {
        this.sources.add(source);
    }

    public void usedBy(RelatedStream user)
    {
        this.users.add(user);
    }

    public void endsAnother()
    {
        this.isSignal = true;
    }

    public void add(Gate gate)
    {
        this.gates.add(gate);
    }

    public void add(LaneOrder order)
    {
        this.orders.add(order);
    }

    /**
     * What is read of it further than {@code distance} past {@code other} would only wait there. To call once each stream
     * has its sources.
     */
    public void limit(RelatedStream other, Duration distance)
    {
        for (RelatedStream read : this.roots())
        {
            for (RelatedStream behind : other.roots())
            {
                if (read != behind)
                    read.limits.add(new Limit(behind, distance));
            }
        }
    }

    /**
     * The items of {@code other} look into this one, up to {@code distance} after their time. What is read of it further than
     * that is kept for those to come, so there is a limit to it. To call once each stream has its sources.
     *
     * @param waits whether they wait for it to be that far
     */
    public void lookedIntoBy(RelatedStream other, Duration distance, boolean waits)
    {
        for (RelatedStream read : this.roots())
        {
            for (RelatedStream looker : other.roots())
            {
                if (read != looker)
                    read.lookers.add(new Looker(new Limit(looker, distance), waits));
            }
        }
    }

    /**
     * @return the streams that are read for this one: itself, or those it comes from
     */
    private Set<RelatedStream> roots()
    {
        if (this.sources.isEmpty())
            return Set.of(this);
        var roots = new LinkedHashSet<RelatedStream>();
        this.sources.forEach(source -> roots.addAll(source.roots()));
        return roots;
    }

    /**
     * Its first item takes the index that follows the last one of the stream it replaces. To call once it has its gates.
     */
    public void startAfter(RelatedStream previous)
    {
        this.items = previous.items;
        this.told = previous.items;
        this.firstOpen = previous.items;
        this.gates.forEach(gate -> gate.startAt(previous.items));
    }

    /**
     * Ends as the stream it replaces did.
     */
    public void endAs(RelatedStream previous)
    {
        this.hasEnded = previous.hasEnded;
        this.hasNoMore = previous.hasNoMore;
        this.isHalted = previous.isHalted;
        this.isTold = previous.isTold;
    }

    public boolean hasEnded()
    {
        return this.hasEnded;
    }

    /**
     * Opens its next item, whose time isn't known.
     */
    public RelatedItem open(Optional<Object> lane)
    {
        var item = new RelatedItem(this, new Scope.Item(Scope.ROOT, this.generator, this.items++), lane);
        this.running++;
        this.open.put(item.index(), item);
        this.orders.forEach(order -> order.opened(item));
        this.ahead = this.lookers.stream().anyMatch(looker -> looker.hasEnough(this.watermark)) ? this.ahead + 1 : 0;
        return item;
    }

    /**
     * Opens its next item, made from those of others, which tell its time.
     */
    public RelatedItem openAt(Instant time, Optional<Object> lane)
    {
        var item = this.open(lane);
        item.follows(this.watermark);
        this.told++;
        this.setTime(item, time);
        return item;
    }

    /**
     * The time of an item is known, in generation order.
     *
     * @param time empty if the item will never have one
     */
    public void timed(RelatedItem item, Optional<Instant> time)
    {
        item.follows(this.watermark);
        this.told++;
        if (time.isEmpty())
        {
            this.quiet();
            return;
        }
        this.quietSince = Optional.empty();
        this.isIdle = false;
        this.setTime(item, time.get());
        this.watermark = EventTime.max(this.watermark, EventTime.minus(time.get(), this.watermarks.orElseThrow().lateness()));
        /* The last items may tell theirs once it's over */
        if (!this.hasEnded)
            this.watch.reached(this.generator, this.watermark);
    }

    private void setTime(RelatedItem item, Instant time)
    {
        item.setTime(time);
        if (!item.isLate())
            return;
        this.log.late(item);
        this.watch.missed(this.generator, FlowEvent.Reason.LATE);
    }

    /**
     * What came last of it has no time.
     */
    public void quiet()
    {
        var now = this.clock.instant();
        if (this.quietSince.isEmpty())
        {
            this.quietSince = Optional.of(now);
            this.beforeQuiet = this.items;
        }
        var quiet = Duration.between(this.quietSince.get(), now);
        boolean wasIdle = this.isIdle;
        this.isIdle = this.told >= this.beforeQuiet && this.watermarks.flatMap(Watermarks::idleAfter).filter(limit -> quiet.compareTo(limit) >= 0).isPresent();
        if (this.isIdle && !wasIdle)
            this.log.idle(quiet, now);
    }

    /**
     * Its generator is asked for an item, or is back.
     */
    public void setRead(boolean isRead)
    {
        this.isRead = isRead;
    }

    /**
     * No item is to come in this run.
     *
     * @param isComplete whether that also holds for the next one
     */
    public void end(boolean isComplete)
    {
        this.hasEnded = true;
        this.hasNoMore = isComplete;
        this.watch.over(this.generator);
    }

    /**
     * Ends it where it is, as an item says so.
     */
    public void stop()
    {
        this.halt();
        this.isTold = true;
    }

    /**
     * Ends it where it is, as nothing needs it any more. It may have been over already, before what is made from it.
     */
    public void halt()
    {
        this.hasEnded = true;
        this.isHalted = true;
        this.watch.over(this.generator);
    }

    /**
     * Goes as far as the streams that its items are made from.
     *
     * @return whether that is further than it was
     */
    public boolean reach(Instant watermark)
    {
        if (!watermark.isAfter(this.watermark))
            return false;
        this.watermark = watermark;
        return true;
    }

    /**
     * @param isIdle whether those that its items are made from are
     * @param farthest how far they can get in this run
     */
    public void follow(boolean isIdle, Instant farthest)
    {
        this.isIdle = isIdle;
        this.farthest = farthest;
    }

    /**
     * An item went as far as it can for the time being.
     *
     * @param isPending which steps may still run
     */
    public void passed(RelatedItem item, Predicate<NodeId> isPending)
    {
        /* Nothing that waits comes before the step that tells the time: it was interrupted, or blocked */
        if (!item.isTold() && this.watermarks.isPresent())
            this.timed(item, Optional.empty());
        for (Gate gate : this.gates)
        {
            if (!isPending.test(gate.step()))
                gate.pass(item.index());
        }
        this.forgetPassed();
    }

    /**
     * An item goes no further, because of what another stream doesn't bring.
     *
     * @param isAbandoned which steps won't run, although they would have
     */
    public void abandoned(RelatedItem item, Predicate<NodeId> isAbandoned)
    {
        for (Gate gate : this.gates)
        {
            if (isAbandoned.test(gate.step()))
                gate.miss(item.index());
        }
    }

    /**
     * None of an item's steps is left to run.
     */
    public void itemClosed()
    {
        this.running--;
        this.forgetPassed();
    }

    void itemWaits()
    {
        this.waiting++;
    }

    void itemWaited()
    {
        this.waiting--;
    }

    public void forgetPassed()
    {
        while (this.firstOpen < this.items)
        {
            for (Gate gate : this.gates)
            {
                if (!gate.isPassed(this.firstOpen))
                    return;
            }
            this.open.remove(this.firstOpen++);
        }
    }

    public boolean isOver()
    {
        return this.hasEnded && !this.isRead;
    }

    public boolean isComplete()
    {
        return this.isOver() && this.hasNoMore;
    }

    public boolean isHalted()
    {
        return this.isHalted;
    }

    /**
     * @return whether an item told it to end, or the stream it goes on from
     */
    private boolean isStopped()
    {
        return this.isTold || !this.sources.isEmpty() && this.sources.getFirst().isStopped();
    }

    /**
     * @return whether anything may still happen in it, for which it may use others
     */
    private boolean isActive()
    {
        return this.isRead || this.running > this.waiting || !this.isHalted && !this.isStopped() && (!this.isOver() || this.waiting > 0);
    }

    /**
     * @return whether it goes on to its own end, whoever uses it
     */
    public boolean hasItsOwnEnd()
    {
        return this.users.isEmpty();
    }

    /**
     * @param seen the streams that were asked already: one has been found of no use so far, as streams that only use each
     *             other don't need anything
     * @return whether it goes on to its own end, or one that does can still use it, directly or through others
     */
    public boolean isNeeded(Set<RelatedStream> seen)
    {
        return this.hasItsOwnEnd() || this.users.stream().anyMatch(user -> seen.add(user) && user.isActive() && user.isNeeded(seen));
    }

    /**
     * @return whether reading it further would only fill windows
     */
    public boolean isHeldBack()
    {
        var limit = this.limit();
        if (limit.isEmpty())
        {
            this.log.notHeldBack();
            return false;
        }

        /* It isn't asked, so nobody knows whether it's quiet */
        if (!this.isIdle)
            this.quietSince = Optional.empty();
        this.log.heldBack(this.watermark, limit.get().other());
        return true;
    }

    private Optional<Limit> limit()
    {
        for (Limit limit : this.limits)
        {
            if (limit.isReached(this.watermark))
                return Optional.of(limit);
        }
        /* What ends another stream has to be read in time */
        if (this.ahead < AHEAD_AT_MOST || this.isSignal)
            return Optional.empty();
        return this.lookers.stream().filter(looker -> looker.isWaitedFor() && looker.hasEnough(this.watermark)).map(Looker::limit).findFirst();
    }

    /**
     * @return whether it's its turn, whatever the others: it may end one of them
     */
    public boolean isAlwaysNext()
    {
        return this.isSignal;
    }

    /**
     * @return whether it could be read, and isn't as far as {@code other}. If it had nothing the last time, or has no time, it
     *         doesn't count
     */
    public boolean isBehind(RelatedStream other)
    {
        return !this.isOver() && this.watermarks.isPresent() && this.quietSince.isEmpty() && this.watermark.isBefore(other.watermark) && this.limit().isEmpty();
    }

    public NodeId generator()
    {
        return this.generator;
    }

    public Optional<Watermarks> watermarks()
    {
        return this.watermarks;
    }

    public StreamLog log()
    {
        return this.log;
    }

    Instant watermark()
    {
        return this.watermark;
    }

    /**
     * @return how far it was before an item that hasn't passed every gate
     */
    Instant watermarkBefore(long item)
    {
        return this.open.get(item).before();
    }

    Instant farthest()
    {
        return this.farthest;
    }

    /**
     * @return the time that it has got to, whether anything comes of it or not: that of the clock went on as much since it's quiet
     */
    public Instant elapsed()
    {
        var elapsed = this.quietSince.map(since -> EventTime.plus(this.watermark, Duration.between(since, this.clock.instant()))).orElse(this.watermark);
        for (RelatedStream source : this.sources)
            elapsed = EventTime.max(elapsed, source.elapsed());
        return elapsed;
    }

    public boolean isIdle()
    {
        return this.isIdle;
    }

    long items()
    {
        return this.items;
    }

    /**
     * @return how many items have their time, or will never have one, in generation order
     */
    long told()
    {
        return this.told;
    }

    public long running()
    {
        return this.running;
    }
}
