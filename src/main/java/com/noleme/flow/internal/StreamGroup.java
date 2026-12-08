package com.noleme.flow.internal;

import com.noleme.flow.Watermarks;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Predicate;

/**
 * The state of a group of related streams during a run: which ones are over, how far each has got, what windows keep of
 * them, and which items wait for another stream. Owned by a single thread, that of the runtime's loop: the serial loop, or
 * the parallel one's scheduler, tells it what happened, then does what {@link #next()} says.
 * <p>
 * It knows the times and the keys of items, and never sees a value. It never runs anything either, so every order of
 * events can be replayed.
 * <p>
 * The watermark of a step is its stream's, as it was before the first item that hasn't passed that step. So nothing is let
 * go while an item that may need it is on its way, whatever the order in which items pass.
 */
final class StreamGroup
{
    /* By generator, a stream made from the items of others after those */
    private final Map<NodeId, State> streams = new LinkedHashMap<>();
    private final Map<NodeId, Gate> gates = new HashMap<>();
    /* By the step whose value brings an item to them: the one that tells its key, or the one that is accumulated */
    private final Map<NodeId, List<Arrival>> arrivals = new HashMap<>();
    private final List<Pairing> pairings = new ArrayList<>();
    private final List<Tumbling> tumblings = new ArrayList<>();
    private final Map<NodeId, Lookup> lookups = new HashMap<>();
    private final Map<NodeId, Wait> waits = new LinkedHashMap<>();
    private final Queue<Change> changes = new ArrayDeque<>();

    /* What the run did, for its log */
    private long late;
    private long unmatched;
    private long dropped;
    private int kept;
    private int mostKept;

    private static final Logger logger = LoggerFactory.getLogger(StreamGroup.class);

    /**
     * How a stream ends.
     */
    private enum End
    {
        /* It has no more items: every window can close */
        COMPLETE,
        /* It may have more in another run, so its windows stay open. What was read of it still gets its answer: the streams
           that serve it go on until nothing of it waits for them */
        STOPPED,
        /* The same, but it was told to end where it is: what waits is given up */
        HALTED,
    }

    /**
     * What the loop has to do, in that order.
     */
    sealed interface Change
    {
        /**
         * Two items matched, which starts an item of the {@link Step.Match}'s stream.
         *
         * @param left the slot of the value that joins
         * @param right the slot of the one it joins with
         */
        record Matched(Item item, Slot left, Slot right) implements Change {}

        /**
         * A window closed, which starts an item of the {@link Step.AccumulateWindow}'s stream.
         *
         * @param start when the window starts
         * @param values the slots of its values, in generation order
         */
        record WindowClosed(Item item, Instant start, List<Slot> values) implements Change {}

        /**
         * What an item waited for has come: that step and those after it can run.
         */
        record Resumed(Item item, NodeId step) implements Change {}

        /**
         * What an item waits for won't come in this run: that step and those after it won't run, and the item is never
         * done.
         */
        record Abandoned(Item item, NodeId step) implements Change {}

        /**
         * A window has no more use for a value.
         */
        record LetGo(Slot value) implements Change {}

        /**
         * A window lets go of a value that may have been needed: its item is never done.
         */
        record Dropped(Slot value) implements Change {}
    }

    StreamGroup(CompiledFlow flow, Unit.Group group)
    {
        for (Unit.Segment segment : group.segments())
        {
            var watermarks = Optional.ofNullable(flow.times().get(segment.generator())).map(time -> ((Step.ItemTime) flow.steps().get(time)).watermarks());
            this.streams.put(segment.generator(), new State(segment.generator(), watermarks));
        }
        Unit.steps(group.segments()).forEach(id -> {
            switch (flow.steps().get(id)) {
                case Step.Match match -> this.relate(match, flow);
                case Step.AccumulateWindow accumulate -> this.relate(accumulate, flow);
                case Step.CombineLatestWithin combine -> this.relate(combine, flow);
                default -> {}
            }
            List<Need> needs = new ArrayList<>();
            for (Requirement requirement : flow.requirements().get(id))
            {
                if (requirement instanceof Requirement.Passed(var step, _, var distance))
                {
                    needs.add(new Need(this.gate(step, flow), distance));
                    limit(this.streamOf(id, flow), this.streamOf(step, flow), distance);
                }
            }
            if (!needs.isEmpty())
                this.waits.put(id, new Wait(id, needs));
        });
        flow.serves().forEach((stream, served) -> {
            if (this.streams.containsKey(stream))
                served.forEach(other -> this.streams.get(stream).served.add(this.streams.get(other)));
        });
    }

    private void relate(Step.Match match, CompiledFlow flow)
    {
        var output = this.streams.get(match.id());
        var left = this.gate(match.left().key(), flow);
        var right = this.gate(match.right().key(), flow);
        output.sources.addAll(List.of(left.stream, right.stream));
        var pairing = new Pairing(match, output, left, right, new Kept(match.distance()), new Kept(match.distance()));
        this.pairings.add(pairing);
        this.arrival(match.left().key(), (item, key) -> this.join(pairing, item, key, true));
        this.arrival(match.right().key(), (item, key) -> this.join(pairing, item, key, false));
        limit(left.stream, right.stream, match.distance());
        limit(right.stream, left.stream, match.distance());
    }

    private void relate(Step.AccumulateWindow accumulate, CompiledFlow flow)
    {
        var output = this.streams.get(accumulate.id());
        var input = this.gate(accumulate.input(), flow);
        output.sources.add(input.stream);
        var tumbling = new Tumbling(accumulate, output, input, new TreeMap<>());
        this.tumblings.add(tumbling);
        this.arrival(accumulate.input(), (item, _) -> this.collect(tumbling, item));
    }

    private void relate(Step.CombineLatestWithin combine, CompiledFlow flow)
    {
        var lookup = new Lookup(combine, this.gate(combine.id(), flow), this.gate(combine.latest().key(), flow), new Kept(combine.distance()));
        this.lookups.put(combine.id(), lookup);
        this.arrival(combine.input().key(), (item, key) -> {
            item.keys.put(combine.id(), Optional.ofNullable(key));
            return false;
        });
        this.arrival(combine.latest().key(), (item, key) -> {
            if (item.isLate())
                return false;
            lookup.latest.addLatest(item, key, item.time());
            return true;
        });
    }

    private void arrival(NodeId step, Arrival arrival)
    {
        this.arrivals.computeIfAbsent(step, _ -> new ArrayList<>()).add(arrival);
    }

    private State streamOf(NodeId step, CompiledFlow flow)
    {
        return this.streams.get(flow.generatorOf(step).orElseThrow());
    }

    private Gate gate(NodeId step, CompiledFlow flow)
    {
        return this.gates.computeIfAbsent(step, _ -> {
            var gate = new Gate(step, this.streamOf(step, flow));
            gate.stream.gates.add(gate);
            return gate;
        });
    }

    /**
     * What is read of {@code stream} further than {@code distance} past {@code other} would only wait there.
     */
    private static void limit(State stream, State other, Duration distance)
    {
        for (State read : stream.roots())
        {
            for (State behind : other.roots())
            {
                if (read != behind)
                    read.limits.add(new Limit(behind, distance));
            }
        }
    }

    /**
     * A generator is asked for an item, and may bring one even if its stream ends meanwhile. To call only if something else
     * can happen before it's back.
     */
    void reading(NodeId generator)
    {
        this.streams.get(generator).isRead = true;
    }

    /**
     * A generator yielded an item.
     */
    Item generated(NodeId generator)
    {
        var stream = this.streams.get(generator);
        stream.quietSince = Optional.empty();
        stream.idle = false;
        var item = this.open(stream, Optional.empty());
        this.back(stream);
        return item;
    }

    /**
     * A generator had nothing.
     *
     * @param now the wall-clock time, which only tells how long the stream has been quiet
     */
    void skipped(NodeId generator, Instant now)
    {
        var stream = this.streams.get(generator);
        if (stream.quietSince.isEmpty())
            stream.quietSince = Optional.of(now);
        var quiet = Duration.between(stream.quietSince.get(), now);
        stream.idle = stream.watermarks.flatMap(Watermarks::idleAfter).filter(limit -> quiet.compareTo(limit) >= 0).isPresent();
        this.back(stream);
    }

    /**
     * A generator has no more items: its stream is complete.
     */
    void ended(NodeId generator)
    {
        var stream = this.streams.get(generator);
        stream.isRead = false;
        stream.end = Optional.of(End.COMPLETE);
    }

    /**
     * A generator interrupted, or never starts: its stream won't generate again in this run, although it may have more
     * items.
     */
    void stopped(NodeId generator)
    {
        var stream = this.streams.get(generator);
        this.back(stream);
        this.end(stream, End.STOPPED);
    }

    /**
     * Ends a stream where it is, as soon as its generator is back: what waits for others goes no further.
     */
    void stop(NodeId generator)
    {
        this.end(this.streams.get(generator), End.HALTED);
    }

    /**
     * A stream ends once, except that one that stopped by itself can still be told to end where it is.
     */
    private void end(State stream, End end)
    {
        if (stream.end.isEmpty() || stream.end.get() == End.STOPPED && end == End.HALTED)
            stream.end = Optional.of(end);
    }

    private void back(State stream)
    {
        stream.isRead = false;
    }

    /**
     * The time of an item is known, in generation order: each item before it already has its own, or will never have one.
     *
     * @param time empty if the item will never have one: it relates to nothing
     */
    void timed(Item item, Optional<Instant> time)
    {
        item.before = Optional.of(item.stream.watermark);
        if (time.isEmpty())
            return;
        this.setTime(item, time.get());
        var watermark = EventTime.minus(time.get(), item.stream.watermarks.orElseThrow().lateness());
        item.stream.watermark = EventTime.max(item.stream.watermark, watermark);
    }

    /**
     * An item has the value of a step that some windows read.
     *
     * @param step the step that completed
     * @param key its value if it tells a key, which is ignored otherwise
     * @return how many windows keep the item, each until a {@link Change.LetGo} or a {@link Change.Dropped}
     */
    int arrived(Item item, NodeId step, Object key)
    {
        /* The time of an item can be interrupted, and a step still run after it: an accumulator, on nothing */
        if (item.time.isEmpty())
            return 0;

        int keeping = 0;
        for (Arrival arrival : this.arrivals.getOrDefault(step, List.of()))
        {
            if (arrival.isKept(item, key))
                keeping++;
        }
        this.kept += keeping;
        this.mostKept = Math.max(this.mostKept, this.kept);
        return keeping;
    }

    /**
     * @param step a {@link Step.CombineLatestWithin} whose item is there
     * @return the slot of the value it reads, which stays there for as long as the changes that come next aren't applied
     */
    Optional<Slot> latest(Item item, NodeId step)
    {
        if (item.time.isEmpty())
            return Optional.empty();

        var lookup = this.lookups.get(step);
        return lookup.latest.latest(item.keys.remove(step).orElse(null), item.time())
            .map(entry -> new Slot(lookup.step.latest().value(), entry.item.scope))
        ;
    }

    /**
     * @param step a step that waits for other streams, whose item is there
     * @return whether it has to wait: a {@link Change.Resumed} or a {@link Change.Abandoned} then comes
     */
    boolean mustWait(Item item, NodeId step)
    {
        var wait = this.waits.get(step);
        if (item.time.isEmpty() || wait.isOver(item))
            return false;
        wait.items.add(item);
        if (item.waits++ == 0)
            item.stream.waiting++;
        return true;
    }

    private static void waited(Item item)
    {
        if (--item.waits == 0)
            item.stream.waiting--;
    }

    /**
     * An item went as far as it can for the time being: each of its steps ran, or never will.
     *
     * @param isPending which steps, on the contrary, may still run
     */
    void passed(Item item, Predicate<NodeId> isPending)
    {
        for (Gate gate : item.stream.gates)
        {
            if (!isPending.test(gate.step))
                gate.pass(item.scope.index());
        }
        item.stream.forgetPassed();
    }

    /**
     * An item is past a step, which ran, or never will.
     */
    void passed(Item item, NodeId step)
    {
        Optional.ofNullable(this.gates.get(step)).ifPresent(gate -> {
            gate.pass(item.scope.index());
            item.stream.forgetPassed();
        });
    }

    /**
     * A step of an item won't run, because of what {@link Change.Abandoned} said, although it would have.
     */
    void abandoned(Item item, NodeId step)
    {
        Optional.ofNullable(this.gates.get(step)).ifPresent(gate -> gate.missed.add(item.scope.index()));
    }

    /**
     * An item goes no further, because of what {@link Change.Abandoned} said.
     *
     * @param isAbandoned which steps won't run, although they would have
     */
    void abandoned(Item item, Predicate<NodeId> isAbandoned)
    {
        for (Gate gate : item.stream.gates)
        {
            if (isAbandoned.test(gate.step))
                gate.missed.add(item.scope.index());
        }
    }

    /**
     * None of the item's steps is left to run.
     */
    void closed(Item item)
    {
        item.stream.running--;
        item.stream.forgetPassed();
    }

    /**
     * @return the generator of each stream, one made from the items of others after those
     */
    Set<NodeId> generators()
    {
        return this.streams.keySet();
    }

    boolean isOver(NodeId generator)
    {
        return this.streams.get(generator).isOver();
    }

    /**
     * @return whether reading the stream further would only fill windows: another one, still read, has to catch up first
     */
    boolean isHeldBack(NodeId generator)
    {
        return this.streams.get(generator).isHeldBack();
    }

    /**
     * @return whether it's the stream's turn: no other that could take it is less far. One that had nothing the last time
     *         doesn't count, nor does one that has no time
     */
    boolean isBehind(NodeId generator)
    {
        var stream = this.streams.get(generator);
        for (State other : this.streams.values())
        {
            if (!other.isOver() && other.watermarks.isPresent() && other.quietSince.isEmpty() && other.watermark.isBefore(stream.watermark) && !other.isHeldBack())
                return false;
        }
        return true;
    }

    /**
     * @return what the loop has to do next, empty once nothing more comes of what it told
     */
    Optional<Change> next()
    {
        if (this.changes.isEmpty())
            this.advance();
        return Optional.ofNullable(this.changes.poll());
    }

    /**
     * To call once every stream that is read is over, and nothing is left to do.
     */
    void finish()
    {
        for (State stream : this.streams.values())
        {
            if (!stream.isOver() || stream.running > 0)
                throw new IllegalStateException("Internal error: the stream of " + stream.generator + " didn't end, with " + stream.running + " items running");
        }
        if (this.streams.values().stream().anyMatch(stream -> stream.watermarks.isPresent()))
            logger.info("Streams {} are over: {} late items, {} unmatched, {} dropped, {} kept at most", this.streams.keySet(), this.late, this.unmatched, this.dropped, this.mostKept);
    }

    private Item open(State stream, Optional<Instant> time)
    {
        var item = new Item(stream, new Scope.Item(Scope.ROOT, stream.generator, stream.items++));
        stream.running++;
        stream.open.put(item.scope.index(), item);
        if (time.isPresent())
        {
            item.before = Optional.of(stream.watermark);
            this.setTime(item, time.get());
        }
        return item;
    }

    private void setTime(Item item, Instant time)
    {
        item.time = Optional.of(time);
        if (item.isLate())
        {
            this.late++;
            logger.debug("Item {} is late: its time is {}, and its stream was at {}", item.scope, time, item.before());
        }
    }

    private boolean join(Pairing pairing, Item item, Object key, boolean isLeft)
    {
        if (item.isLate())
            return false;

        var step = pairing.step;
        var entry = (isLeft ? pairing.left : pairing.right).add(item, key, item.time());
        if (pairing.output.isOver())
            return true;
        for (var match : (isLeft ? pairing.right : pairing.left).within(key, item.time()))
        {
            entry.matched = true;
            match.matched = true;
            this.changes.add(new Change.Matched(
                this.open(pairing.output, Optional.of(EventTime.max(item.time(), match.time))),
                new Slot(step.left().value(), (isLeft ? item : match.item).scope),
                new Slot(step.right().value(), (isLeft ? match.item : item).scope)
            ));
        }
        return true;
    }

    /**
     * An item that is behind its stream's watermark is taken in all the same if its window is still open.
     */
    private boolean collect(Tumbling tumbling, Item item)
    {
        var start = EventTime.windowStart(item.time(), tumbling.step.size());
        if (!EventTime.plus(start, tumbling.step.size()).isAfter(item.before()))
            return false;
        tumbling.open.computeIfAbsent(start, _ -> new TreeMap<>()).put(item.scope.index(), item);
        return true;
    }

    /**
     * Works out what follows from where each stream is, until nothing more does.
     */
    private void advance()
    {
        boolean moved = true;
        while (moved)
        {
            moved = false;
            for (State stream : this.streams.values())
            {
                if (stream.end.isEmpty() && this.isUnneeded(stream))
                {
                    /* Never complete: that nothing needs more of it doesn't mean that there isn't more */
                    this.end(stream, stream.served.stream().anyMatch(State::isHalted) ? End.HALTED : End.STOPPED);
                    moved = true;
                }
            }
            for (Pairing pairing : this.pairings)
                moved |= this.advance(pairing);
            for (Tumbling tumbling : this.tumblings)
                moved |= this.advance(tumbling);
            for (Lookup lookup : this.lookups.values())
                moved |= this.advance(lookup);
        }
        for (Wait wait : this.waits.values())
            this.advance(wait);
    }

    /**
     * @return whether a stream only serves others that are over, and have no item that runs or that waits for it. What
     *         waits in one that was told to end where it is doesn't count
     */
    private boolean isUnneeded(State stream)
    {
        if (stream.served.isEmpty())
            return false;
        for (State other : stream.served)
        {
            long busy = other.isHalted() ? other.running - other.waiting : other.running;
            if (!other.isOver() || busy > 0 || !other.isHalted() && this.isAwaited(stream, other))
                return false;
        }
        return true;
    }

    /**
     * @return whether a window keeps items of {@code other} until {@code stream} has passed them
     */
    private boolean isAwaited(State stream, State other)
    {
        for (Pairing pairing : this.pairings)
        {
            if (pairing.leftGate.stream == other && pairing.rightGate.stream == stream && !pairing.left.isEmpty())
                return true;
            if (pairing.rightGate.stream == other && pairing.leftGate.stream == stream && !pairing.right.isEmpty())
                return true;
        }
        return false;
    }

    private boolean advance(Pairing pairing)
    {
        var output = pairing.output;
        var left = pairing.leftGate;
        var right = pairing.rightGate;
        var step = pairing.step;
        if (output.isOver())
            return this.release(pairing.left, step.left(), output.isComplete()) | this.release(pairing.right, step.right(), output.isComplete());

        boolean moved = this.expire(pairing.right, step.right(), left.seenFrom(right), true) | this.expire(pairing.left, step.left(), right.seenFrom(left), true);
        if (left.isCutShort())
            moved |= this.release(pairing.right, step.right(), false);
        if (right.isCutShort() && this.release(pairing.left, step.left(), false))
        {
            pairing.isCutShort = true;
            moved = true;
        }

        output.idle = left.isIdle() && right.isIdle();
        if (!output.idle)
        {
            var watermark = left.isIdle() ? right.watermark()
                : right.isIdle() ? left.watermark()
                : EventTime.min(left.watermark(), right.watermark())
            ;
            moved |= output.reach(watermark);
        }
        /* Nothing is left to match. The other side may go on, for others */
        if (left.isClosed() && pairing.left.isEmpty())
        {
            this.end(output, left.isComplete() && pairing.isCutShort ? End.STOPPED : left.end());
            moved = true;
        }
        return moved;
    }

    private boolean advance(Tumbling tumbling)
    {
        var output = tumbling.output;
        var input = tumbling.input;
        if (output.isOver())
            return this.release(tumbling, output.isComplete());

        boolean moved = false;
        var watermark = input.watermark();
        while (!tumbling.open.isEmpty() && !EventTime.plus(tumbling.open.firstKey(), tumbling.step.size()).isAfter(watermark))
        {
            var window = tumbling.open.pollFirstEntry();
            var values = window.getValue().values().stream()
                .map(item -> new Slot(tumbling.step.input(), item.scope))
                .toList()
            ;
            var item = this.open(output, Optional.of(EventTime.plus(window.getKey(), tumbling.step.size())));
            this.changes.add(new Change.WindowClosed(item, window.getKey(), values));
            values.forEach(value -> this.release(value, true));
            moved = true;
        }
        output.idle = input.isIdle();
        moved |= output.reach(watermark);
        if (input.isClosed())
        {
            this.end(output, input.end());
            moved = true;
        }
        return moved;
    }

    private boolean advance(Lookup lookup)
    {
        var side = lookup.step.latest();
        boolean moved = this.expire(lookup.latest, side, lookup.gate.seenFrom(lookup.latestGate), false);
        return lookup.gate.isCutShort() ? moved | this.release(lookup.latest, side, false) : moved;
    }

    private void advance(Wait wait)
    {
        while (!wait.items.isEmpty() && wait.isOver(wait.items.peek()))
        {
            var item = wait.items.poll();
            waited(item);
            this.changes.add(new Change.Resumed(item, wait.step));
        }

        if (wait.needs.stream().noneMatch(need -> need.gate.isCutShort()))
            return;
        wait.items.removeIf(item -> {
            if (wait.needs.stream().noneMatch(need -> need.gate.isCutShort() && !need.isMet(item)))
                return false;
            this.dropped++;
            waited(item);
            logger.debug("Item {} waits at {} for what this run doesn't bring: it goes no further", item.scope, wait.step);
            this.changes.add(new Change.Abandoned(item, wait.step));
            return true;
        });
    }

    private boolean expire(Kept side, Step.Side steps, Instant watermark, boolean isMatched)
    {
        var expired = side.expire(watermark);
        for (var entry : expired)
        {
            if (isMatched && !entry.matched)
            {
                this.unmatched++;
                logger.debug("Item {} matched nothing at {}", entry.item.scope, steps.key());
            }
            this.release(new Slot(steps.value(), entry.item.scope), true);
        }
        return !expired.isEmpty();
    }

    /**
     * @param isDone whether nothing more was to come of what is kept, or it's cut short
     * @return whether anything was kept
     */
    private boolean release(Kept side, Step.Side steps, boolean isDone)
    {
        var entries = side.clear();
        entries.forEach(entry -> this.release(new Slot(steps.value(), entry.item.scope), isDone));
        return !entries.isEmpty();
    }

    private boolean release(Tumbling tumbling, boolean isDone)
    {
        boolean any = !tumbling.open.isEmpty();
        tumbling.open.values().forEach(window -> window.values().forEach(item -> this.release(new Slot(tumbling.step.input(), item.scope), isDone)));
        tumbling.open.clear();
        return any;
    }

    private void release(Slot value, boolean isDone)
    {
        this.kept--;
        if (isDone)
            this.changes.add(new Change.LetGo(value));
        else {
            this.dropped++;
            logger.debug("The value of {} is dropped: what it was kept for doesn't come in this run", value);
            this.changes.add(new Change.Dropped(value));
        }
    }

    /**
     * An item of one of the streams.
     */
    static final class Item
    {
        private final State stream;
        private final Scope.Item scope;
        /* How far the stream was before it, once the items before it have their times */
        private Optional<Instant> before = Optional.empty();
        private Optional<Instant> time = Optional.empty();
        /* How many of its steps wait for another stream */
        private int waits;
        /* For each step to come that reads the latest value of a key, that key */
        private final Map<NodeId, Optional<Object>> keys = new HashMap<>();

        private Item(State stream, Scope.Item scope)
        {
            this.stream = stream;
            this.scope = scope;
        }

        Scope.Item scope()
        {
            return this.scope;
        }

        /**
         * Every step that relates its item to another stream comes after the one that tells its time.
         */
        private Instant time()
        {
            return this.time.orElseThrow(() -> new IllegalStateException("Internal error: the time of " + this.scope + " isn't known"));
        }

        /**
         * While some items before it have no time yet, the stream is no further than it will be.
         */
        private Instant before()
        {
            return this.before.orElse(this.stream.watermark);
        }

        /**
         * @return whether the stream was already past it: what it relates to may be gone
         */
        private boolean isLate()
        {
            return this.time().isBefore(this.before());
        }
    }

    private static final class State
    {
        final NodeId generator;
        /* Of a stream that is read, and has a time */
        final Optional<Watermarks> watermarks;
        /* The streams whose items make its own, empty for a stream that is read */
        final Set<State> sources = new LinkedHashSet<>();
        /* If it only serves others, those */
        final List<State> served = new ArrayList<>();
        final List<Gate> gates = new ArrayList<>();
        final List<Limit> limits = new ArrayList<>();

        long items;
        /* How many aren't closed, and how many of those have a step that waits for another stream */
        long running;
        long waiting;
        /* The items that haven't passed every gate, from the first of them on */
        final Map<Long, Item> open = new HashMap<>();
        long firstOpen;
        /* Up to its last item that has a time: once it's over, a gate that every item has passed says so */
        Instant watermark = EventTime.NONE_YET;
        /* Its generator is asked for an item: even if it's told to end meanwhile, it isn't over until that call is */
        boolean isRead;
        Optional<End> end = Optional.empty();
        /* If its generator had nothing the last time, since when, in wall-clock time */
        Optional<Instant> quietSince = Optional.empty();
        boolean idle;

        State(NodeId generator, Optional<Watermarks> watermarks)
        {
            this.generator = generator;
            this.watermarks = watermarks;
        }

        boolean isOver()
        {
            return this.end.isPresent() && !this.isRead;
        }

        boolean isComplete()
        {
            return this.isOver() && this.end.get() == End.COMPLETE;
        }

        boolean isHalted()
        {
            return this.isOver() && this.end.get() == End.HALTED;
        }

        /**
         * @return the streams that are read for this one: itself, or those it comes from
         */
        Set<State> roots()
        {
            if (this.sources.isEmpty())
                return Set.of(this);
            var roots = new LinkedHashSet<State>();
            this.sources.forEach(source -> roots.addAll(source.roots()));
            return roots;
        }

        boolean isHeldBack()
        {
            for (Limit limit : this.limits)
            {
                if (!limit.other.isOver() && !limit.other.idle && EventTime.isPast(this.watermark, limit.other.watermark, limit.distance))
                    return true;
            }
            return false;
        }

        /**
         * @return whether that is further than it was
         */
        boolean reach(Instant watermark)
        {
            if (!watermark.isAfter(this.watermark))
                return false;
            this.watermark = watermark;
            return true;
        }

        void forgetPassed()
        {
            while (this.firstOpen < this.items)
            {
                for (Gate gate : this.gates)
                {
                    if (gate.next <= this.firstOpen)
                        return;
                }
                this.open.remove(this.firstOpen++);
            }
        }
    }

    /**
     * A stream isn't read while it's past the other one by more than that.
     */
    private record Limit(State other, Duration distance) {}

    /**
     * How far a stream is at one of its steps, which others look at.
     */
    private static final class Gate
    {
        final NodeId step;
        final State stream;
        /* Every item before this one has passed */
        long next;
        /* The items after it that have */
        final Set<Long> ahead = new HashSet<>();
        /* The items that never will, although they would have if another stream had gone on */
        final Set<Long> missed = new HashSet<>();

        Gate(NodeId step, State stream)
        {
            this.step = step;
            this.stream = stream;
        }

        void pass(long index)
        {
            if (index < this.next)
                return;
            this.ahead.add(index);
            while (this.ahead.remove(this.next))
                this.next++;
        }

        Instant watermark()
        {
            if (this.next < this.stream.items)
                return this.stream.open.get(this.next).before();
            return this.stream.isComplete() ? EventTime.COMPLETE : this.stream.watermark;
        }

        /**
         * An idle stream counts as being as far as the one that looks at it.
         */
        Instant seenFrom(Gate other)
        {
            return this.isIdle() ? EventTime.max(this.watermark(), other.watermark()) : this.watermark();
        }

        boolean isIdle()
        {
            return this.stream.idle && !this.stream.isOver() && this.next == this.stream.items;
        }

        /**
         * @return whether no item is to come
         */
        boolean isClosed()
        {
            return this.stream.isOver() && this.next + this.ahead.size() + this.missed.size() == this.stream.items;
        }

        boolean isComplete()
        {
            return this.isClosed() && this.stream.isComplete() && this.missed.isEmpty();
        }

        /**
         * @return how the stream ended for what comes after the step, once it's closed: some items may never have passed
         */
        End end()
        {
            var end = this.stream.end.orElseThrow();
            return end == End.COMPLETE && !this.isComplete() ? End.STOPPED : end;
        }

        /**
         * @return whether no item is to come in this run, although there would be some in another
         */
        boolean isCutShort()
        {
            return this.isClosed() && !this.isComplete();
        }
    }

    /**
     * Something of an item reached a window.
     */
    @FunctionalInterface
    private interface Arrival
    {
        /**
         * @return whether the window keeps the item's value
         */
        boolean isKept(Item item, Object key);
    }

    private static final class Pairing
    {
        final Step.Match step;
        final State output;
        final Gate leftGate;
        final Gate rightGate;
        final Kept left;
        final Kept right;
        /* Items that join were dropped before all they could match had come */
        boolean isCutShort;

        Pairing(Step.Match step, State output, Gate leftGate, Gate rightGate, Kept left, Kept right)
        {
            this.step = step;
            this.output = output;
            this.leftGate = leftGate;
            this.rightGate = rightGate;
            this.left = left;
            this.right = right;
        }
    }

    /**
     * @param open the items of each window that isn't closed, by start, in generation order
     */
    private record Tumbling(Step.AccumulateWindow step, State output, Gate input, NavigableMap<Instant, NavigableMap<Long, Item>> open) {}

    /**
     * @param gate where the items that read are
     * @param latestGate where those that are read are
     */
    private record Lookup(Step.CombineLatestWithin step, Gate gate, Gate latestGate, Kept latest) {}

    /**
     * Another stream has to be past an item's time, at that step, by that much.
     */
    private record Need(Gate gate, Duration distance)
    {
        boolean isMet(Item item)
        {
            return this.gate.isIdle() || EventTime.isPast(this.gate.watermark(), item.time(), this.distance);
        }
    }

    /**
     * The items that wait before one step.
     */
    private static final class Wait
    {
        final NodeId step;
        final List<Need> needs;
        /* Those with the earliest times can go first */
        final Queue<Item> items = new PriorityQueue<>(Comparator.comparing(Item::time).thenComparing(item -> item.scope.index()));

        Wait(NodeId step, List<Need> needs)
        {
            this.step = step;
            this.needs = needs;
        }

        boolean isOver(Item item)
        {
            return this.needs.stream().allMatch(need -> need.isMet(item));
        }
    }
}
