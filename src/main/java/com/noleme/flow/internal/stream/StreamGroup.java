package com.noleme.flow.internal.stream;

import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Requirement;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.model.Unit;
import com.noleme.flow.internal.stream.progress.Change;
import com.noleme.flow.internal.stream.progress.Changes;
import com.noleme.flow.internal.stream.progress.Gate;
import com.noleme.flow.internal.stream.progress.RelatedItem;
import com.noleme.flow.internal.stream.progress.RelatedStream;
import com.noleme.flow.internal.stream.progress.StreamLog;
import com.noleme.flow.internal.stream.window.LookupWindow;
import com.noleme.flow.internal.stream.window.MatchWindows;
import com.noleme.flow.internal.stream.window.TumblingWindows;
import com.noleme.flow.internal.stream.window.Windowing;
import com.noleme.flow.internal.watch.Watch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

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
public final class StreamGroup
{
    /* By generator, a stream made from the items of others after those */
    private final Map<NodeId, RelatedStream> streams = new LinkedHashMap<>();
    private final Map<NodeId, Gate> gates = new HashMap<>();
    /* By the step whose value brings an item to them: the one that tells its key, or the one that is accumulated. Each takes
       the item and its key, and tells whether the window keeps the item's value */
    private final Map<NodeId, List<BiPredicate<RelatedItem, Object>>> arrivals = new HashMap<>();
    private final List<MatchWindows> matches = new ArrayList<>();
    private final List<TumblingWindows> tumblings = new ArrayList<>();
    private final Map<NodeId, LookupWindow> lookups = new LinkedHashMap<>();
    private final Map<NodeId, WaitingStep> waits = new LinkedHashMap<>();
    private final Changes changes;
    private final Watch watch;
    /* Only tells how long a stream has been quiet, or held back */
    private final InstantSource clock;

    private final CompiledFlow flow;
    private final Unit.Group group;
    /* The streams that ended only to start over, and those that were ended for good: an item said so, or nothing needs them any more */
    private final Set<NodeId> restarting = new HashSet<>();
    private final Set<NodeId> halted = new HashSet<>();

    /* A group may start over many times before anything comes of it, which isn't worth telling */
    private boolean hadItems;

    /* The first stream that was told to end, if one was */
    private Optional<StreamLog.Told> ended = Optional.empty();

    private static final Logger logger = LoggerFactory.getLogger(StreamGroup.class);

    public StreamGroup(CompiledFlow flow, Unit.Group group, InstantSource clock, Watch watch)
    {
        this.watch = watch;
        this.changes = new Changes(watch);
        this.flow = flow;
        this.group = group;
        this.clock = clock;
        for (Unit.Segment segment : group.segments())
        {
            var watermarks = Optional.ofNullable(flow.times().get(segment.generator())).map(time -> ((Step.ItemTime) flow.steps().get(time)).watermarks());
            this.streams.put(segment.generator(), new RelatedStream(segment.generator(), watermarks, clock, watch));
        }
        Unit.steps(group.segments()).forEach(id -> {
            this.addWindows(id, flow);
            this.addWait(id, flow);
        });
        /* Which streams are read for another is only known once each has its sources */
        this.matches.forEach(MatchWindows::limitStreams);
        this.lookups.values().forEach(LookupWindow::limitStreams);
        this.waits.values().forEach(WaitingStep::limitStreams);
        flow.users().forEach((stream, users) -> {
            if (this.streams.containsKey(stream))
                users.forEach(user -> this.streams.get(stream).usedBy(this.streams.get(user)));
        });
        flow.stops().forEach((signal, stream) -> {
            if (this.streams.containsKey(stream))
                this.streamOf(signal, flow).endsAnother();
        });
    }

    private void addWindows(NodeId id, CompiledFlow flow)
    {
        switch (flow.steps().get(id)) {
            case Step.Match match -> {
                var output = this.streams.get(id);
                var left = this.gate(match.left().key(), flow);
                var right = this.gate(match.right().key(), flow);
                output.madeFrom(left.stream());
                output.madeFrom(right.stream());
                var windows = new MatchWindows(match, output, left, right, this.changes);
                this.matches.add(windows);
                this.addArrival(match.left().key(), windows::addLeft);
                this.addArrival(match.right().key(), windows::addRight);
            }
            case Step.AccumulateWindow accumulate -> {
                var output = this.streams.get(id);
                var input = this.gate(accumulate.input(), flow);
                output.madeFrom(input.stream());
                var windows = new TumblingWindows(accumulate, output, input, this.changes);
                this.tumblings.add(windows);
                this.addArrival(accumulate.input(), (item, _) -> windows.add(item));
            }
            case Step.CombineWithin combine -> {
                var window = new LookupWindow(combine, this.gate(id, flow), this.gate(combine.read().key(), flow), this.changes);
                this.lookups.put(id, window);
                this.addArrival(combine.input().key(), window::addReader);
                this.addArrival(combine.read().key(), window::add);
            }
            default -> {}
        }
    }

    private void addArrival(NodeId step, BiPredicate<RelatedItem, Object> arrival)
    {
        this.arrivals.computeIfAbsent(step, _ -> new ArrayList<>()).add(arrival);
    }

    private void addWait(NodeId id, CompiledFlow flow)
    {
        List<WaitingStep.Need> needs = new ArrayList<>();
        for (Requirement requirement : flow.requirements().get(id))
        {
            if (requirement instanceof Requirement.Passed(var step, _, var distance))
                needs.add(new WaitingStep.Need(this.gate(step, flow), distance));
        }
        if (!needs.isEmpty())
            this.waits.put(id, new WaitingStep(id, this.streamOf(id, flow), needs, goesOnAfter(id, flow), this.changes));
    }

    /**
     * @return whether something in an item that skips the step can run after it
     */
    private static boolean goesOnAfter(NodeId step, CompiledFlow flow)
    {
        Optional<NodeId> stream = flow.generatorOf(step);
        Set<NodeId> seen = new HashSet<>();
        Deque<NodeId> left = new ArrayDeque<>(List.of(step));
        while (!left.isEmpty())
        {
            NodeId next = left.poll();
            if (!seen.add(next) || Stream.iterate(flow.generatorOf(next), Optional::isPresent, inner -> flow.enclosingOf(inner.get())).noneMatch(stream::equals))
                continue;
            boolean goesOn = flow.steps().get(next).goesOnAfterSkips() || flow.requirements().get(next).stream()
                .anyMatch(required -> required instanceof Requirement.StreamClosed || seen.contains(required.step()) && flow.goesOnWithout(next, required.step()))
            ;
            if (goesOn)
                return true;
            left.addAll(flow.dependents().getOrDefault(next, List.of()));
        }
        return false;
    }

    private RelatedStream streamOf(NodeId step, CompiledFlow flow)
    {
        return this.streams.get(flow.generatorOf(step).orElseThrow());
    }

    private Gate gate(NodeId step, CompiledFlow flow)
    {
        return this.gates.computeIfAbsent(step, _ -> {
            var gate = new Gate(step, this.streamOf(step, flow));
            gate.stream().add(gate);
            return gate;
        });
    }

    /**
     * A generator is asked for an item, and may bring one even if its stream ends meanwhile. To call only if something else
     * can happen before it's back.
     */
    public void reading(NodeId generator)
    {
        this.streams.get(generator).setRead(true);
    }

    /**
     * A generator yielded an item.
     */
    public RelatedItem generated(NodeId generator, Optional<Object> lane)
    {
        this.hadItems = true;
        var item = this.streams.get(generator).open(lane);
        this.back(generator);
        return item;
    }

    /**
     * A generator had nothing.
     */
    public void skipped(NodeId generator)
    {
        this.streams.get(generator).quiet();
        this.back(generator);
    }

    /**
     * A generator has no more items: its stream is complete.
     */
    public void ended(NodeId generator)
    {
        this.restarting.remove(generator);
        this.back(generator);
        this.streams.get(generator).end(true);
    }

    /**
     * A generator interrupted, or never starts: its stream won't generate again in this run, although it may have more
     * items.
     */
    public void stopped(NodeId generator)
    {
        this.restarting.remove(generator);
        this.back(generator);
        this.streams.get(generator).end(false);
    }

    /**
     * A generator wants its stream to start over: each stream that is read ends where it is, until nothing is left in
     * progress. {@link #restarted()} then replaces this group.
     */
    public void restart(NodeId generator)
    {
        this.back(generator);
        this.streams.forEach((id, stream) -> {
            if (!stream.hasEnded() && this.flow.steps().get(id) instanceof Step.Generate)
            {
                stream.end(false);
                this.restarting.add(id);
            }
        });
    }

    public boolean isRestarting()
    {
        return !this.restarting.isEmpty();
    }

    /**
     * @return the generators that ended on their own: their streams don't start over with the others
     */
    public Set<NodeId> endedBefore()
    {
        return this.streams.keySet().stream().filter(id -> this.hasEndedBefore(id) && !this.halted.contains(id)).collect(Collectors.toSet());
    }

    private boolean hasEndedBefore(NodeId id)
    {
        return this.flow.steps().get(id) instanceof Step.Generate && !this.restarting.contains(id);
    }

    /**
     * To call once every stream is over, and nothing is left to do.
     *
     * @return the same streams, with nothing in their windows, whose items go on from the same number. Those that had ended
     *         before stay so
     */
    public StreamGroup restarted()
    {
        var next = new StreamGroup(this.flow, this.group, this.clock, this.watch);
        this.streams.forEach((id, previous) -> {
            var stream = next.streams.get(id);
            stream.startAfter(previous);
            if (this.halted.contains(id) || this.hasEndedBefore(id))
                stream.endAs(previous);
        });
        next.halted.addAll(this.halted);
        next.ended = this.ended;
        return next;
    }

    /**
     * Ends a stream where it is, as soon as its generator is back: what waits for others goes no further. That holds for one
     * that has already ended too.
     */
    public void stop(NodeId generator)
    {
        this.halted.add(generator);
        this.restarting.remove(generator);
        this.streams.get(generator).stop();
        if (this.ended.isEmpty())
            this.ended = Optional.of(new StreamLog.Told(generator, this.clock.instant()));
    }

    private void back(NodeId generator)
    {
        var stream = this.streams.get(generator);
        stream.setRead(false);
        if (!stream.isOver() && stream.hasItsOwnEnd())
            this.ended.ifPresent(stream.log()::goesOn);
    }

    /**
     * The time of an item is known, in generation order: each item before it already has its own, or will never have one.
     *
     * @param time empty if the item will never have one: it relates to nothing
     */
    public void timed(RelatedItem item, Optional<Instant> time)
    {
        item.stream().timed(item, time);
    }

    /**
     * An item has the value of a step that some windows read.
     *
     * @param step the step that completed
     * @param key its value if it tells a key, which is ignored otherwise
     * @return how many windows keep the item, each until a {@link Change.Released}
     */
    public int arrived(RelatedItem item, NodeId step, Object key)
    {
        /* The time of an item can be interrupted, and a step still run after it: an accumulator, on nothing */
        if (!item.hasTime())
            return 0;

        int keeping = 0;
        for (var arrival : this.arrivals.getOrDefault(step, List.of()))
        {
            if (arrival.test(item, key))
                keeping++;
        }
        this.changes.keep(keeping);
        return keeping;
    }

    /**
     * @param step a {@link Step.CombineWithin} whose item is there
     * @return the slots of the values it reads, which stay there for as long as the changes that come next aren't applied
     */
    public List<Slot> readBy(RelatedItem item, NodeId step)
    {
        return item.hasTime() ? this.lookups.get(step).readBy(item) : List.of();
    }

    /**
     * @param step a step that waits for other streams, whose item is there
     * @param isSkipped whether it won't run, as something before it was skipped: its item only waits for its turn
     * @return whether it has to wait: a {@link Change.Resumed} or a {@link Change.Abandoned} then comes
     */
    public boolean mustWait(RelatedItem item, NodeId step, boolean isSkipped)
    {
        return this.waits.get(step).mustWait(item, isSkipped);
    }

    /**
     * An item went as far as it can for the time being: each of its steps ran, or never will.
     *
     * @param isPending which steps, on the contrary, may still run
     */
    public void passed(RelatedItem item, Predicate<NodeId> isPending)
    {
        item.stream().passed(item, isPending);
        if (item.lane().isEmpty())
            return;
        this.waits.forEach((step, wait) -> {
            if (!isPending.test(step))
                wait.passed(item);
        });
    }

    /**
     * An item is past a step, which ran, or never will.
     */
    public void passed(RelatedItem item, NodeId step)
    {
        Optional.ofNullable(this.gates.get(step)).ifPresent(gate -> {
            gate.pass(item.index());
            item.stream().forgetPassed();
        });
        Optional.ofNullable(this.waits.get(step)).ifPresent(wait -> wait.passed(item));
    }

    /**
     * A step of an item won't run, because of what {@link Change.Abandoned} said, although it would have.
     */
    public void abandoned(RelatedItem item, NodeId step)
    {
        Optional.ofNullable(this.gates.get(step)).ifPresent(gate -> gate.miss(item.index()));
        Optional.ofNullable(this.waits.get(step)).ifPresent(wait -> wait.passed(item));
    }

    /**
     * An item goes no further, because of what {@link Change.Abandoned} said.
     *
     * @param isAbandoned which steps won't run, although they would have
     */
    public void abandoned(RelatedItem item, Predicate<NodeId> isAbandoned)
    {
        item.stream().abandoned(item, isAbandoned);
        this.waits.forEach((step, wait) -> {
            if (isAbandoned.test(step))
                wait.passed(item);
        });
    }

    /**
     * None of the item's steps is left to run.
     */
    public void closed(RelatedItem item)
    {
        item.stream().itemClosed();
    }

    /**
     * @return the generator of each stream, one made from the items of others after those
     */
    public Set<NodeId> generators()
    {
        return this.streams.keySet();
    }

    public boolean isOver(NodeId generator)
    {
        return this.streams.get(generator).isOver();
    }

    /**
     * @return whether reading the stream further would only fill windows: another one, still read, has to catch up first
     */
    public boolean isHeldBack(NodeId generator)
    {
        return this.streams.get(generator).isHeldBack();
    }

    /**
     * @return whether it's the stream's turn: no other that could take it is less far. It's always that of a stream that may
     *         end another
     */
    public boolean isBehind(NodeId generator)
    {
        var stream = this.streams.get(generator);
        if (stream.isAlwaysNext())
            return true;
        for (RelatedStream other : this.streams.values())
        {
            if (other.isBehind(stream))
                return false;
        }
        return true;
    }

    /**
     * @return what the loop has to do next, empty once nothing more comes of what it told
     */
    public Optional<Change> next()
    {
        if (this.changes.isEmpty())
            this.advance();
        return this.changes.poll();
    }

    /**
     * Works out what follows from where each stream is, until nothing more does.
     */
    private void advance()
    {
        boolean moved = true;
        while (moved)
        {
            moved = this.haltUnneeded();
            for (Windowing windows : this.matches)
                moved |= windows.advance();
            for (Windowing windows : this.tumblings)
                moved |= windows.advance();
            for (Windowing window : this.lookups.values())
                moved |= window.advance();
        }
        for (WaitingStep wait : this.waits.values())
            wait.advance();
    }

    /**
     * @return whether there was any
     */
    private boolean haltUnneeded()
    {
        boolean isAny = false;
        for (RelatedStream stream : this.streams.values())
        {
            if (!stream.isHalted() && !stream.isNeeded(new HashSet<>()))
            {
                stream.halt();
                /* Otherwise it may only be for lack of the streams that start over */
                if (!this.isRestarting())
                    this.halted.add(stream.generator());
                isAny = true;
            }
        }
        return isAny;
    }

    /**
     * To call once every stream that is read is over, and nothing is left to do.
     */
    public void finish()
    {
        for (RelatedStream stream : this.streams.values())
        {
            if (!stream.isOver() || stream.running() > 0)
                throw new IllegalStateException("the stream of " + stream.generator() + " didn't end, with " + stream.running() + " items running");
        }
        if ((this.hadItems || !this.isRestarting()) && this.streams.values().stream().anyMatch(stream -> stream.watermarks().isPresent()))
            logger.info("Streams {} are over: {} late items, {}", this.streams.keySet(), this.streams.values().stream().mapToLong(stream -> stream.log().lateItems()).sum(), this.changes.summary());
    }
}
