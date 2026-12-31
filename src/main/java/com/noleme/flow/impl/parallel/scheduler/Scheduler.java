package com.noleme.flow.impl.parallel.scheduler;

import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.stream.StreamGroup;
import com.noleme.flow.internal.stream.progress.Change;
import com.noleme.flow.internal.stream.progress.RelatedItem;
import com.noleme.flow.internal.watch.Watch;

import java.time.InstantSource;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Decides what the parallel runtime runs, and when. It owns the state of one run, applies one {@link Event} at a time,
 * and answers with {@link Command}s. It has no threads, and never sees a value, an actor or an executor, apart from the keys
 * and the times of items, so any order of events can be replayed in a test, and the slots it dispatches can run anywhere.
 * <ul>
 *     <li>A slot waits until each of its requirements ended, then becomes ready. A requirement that ended without
 *     completing blocks the slot instead, and the blocking spreads to the slots that wait for it. A requirement on
 *     another stream is met by that stream's closing.</li>
 *     <li>A stream's activations run one at a time, in order. Each one that generates a value opens an item, whose slots
 *     are created at once. An item closes when all of its slots ended. A stream closes when its generator is done and
 *     none of its items is open: its accumulators run then, even when it generated nothing. An item or a stream that holds
 *     something to close only closes after that.</li>
 *     <li>A stream may be stopped before its generator is done: by a step that ends it, or, if it only serves other
 *     streams, once none of those that are left can use it. Its generator isn't activated again. An activation in flight
 *     goes on, as does the item it may open.</li>
 *     <li>A {@link StreamGroup} says how related streams depend on each other: which ones are over, which one is too far
 *     ahead to be read, what an item waits for, and which items come from those of other streams. An item that only waits
 *     for another stream doesn't count against its own stream's {@code maxParallelism}, until its steps go on.</li>
 *     <li>Ready slots are pulled through {@link #poll(int)}, oldest first, as many as the loop has room for.
 *     A stream has at most {@code maxParallelism} items at work, its outstanding activation counting as one.</li>
 *     <li>An accumulator that takes its items one by one gets them in batches, in generation order, while its stream goes on.
 *     Its slot runs once per batch, one at a time, and ends with the one that follows the stream's closing. A stream opens no
 *     item while too many that are over wait for that.</li>
 *     <li>Items of a stream with the same lane run one at a time, in generation order. One that waits for its turn is open,
 *     and doesn't count as being at work.</li>
 * </ul>
 * Every slot it creates ends exactly once, every item and every stream closes exactly once, and once nothing is in
 * flight, {@link #status()} says whether that held. It knows nothing of failures: the first one ends the run, and the loop
 * then tells it nothing more.
 */
public final class Scheduler
{
    private final Topology topology;
    private final Streams streams;
    private final Groups groups;
    private final Dispatches dispatches;
    private final Lifecycle lifecycle;
    private final Slots slots;
    /* What applying one event produced */
    private final List<Command> commands = new ArrayList<>();
    private boolean started;
    /* The part of the flow that each step belongs to, and the parts in which at least one slot was dispatched */
    private final Map<NodeId, NodeId> parts;
    private final Set<NodeId> startedParts = new HashSet<>();

    /* A dispatch costs about as much as a whole item of a stream with trivial steps, and what waits is in memory */
    private static final int BATCH = 16;
    private static final Command.Reads NOTHING = new Command.Reads.Nothing();

    /**
     * @param clock tells for how long a stream has been quiet
     * @param holds whether an item or a stream that is over holds something to close, both given as in {@link Command.Close}
     */
    public Scheduler(CompiledFlow flow, InstantSource clock, Predicate<Slot> holds, Watch watch)
    {
        this(flow, clock, holds, watch, BATCH);
    }

    /**
     * @param batch how many items make it worth running an accumulator that takes them one by one
     */
    Scheduler(CompiledFlow flow, InstantSource clock, Predicate<Slot> holds, Watch watch, int batch)
    {
        Objects.requireNonNull(holds, "holds cannot be null");
        Objects.requireNonNull(clock, "clock cannot be null");

        this.topology = new Topology(flow);
        this.parts = flow.parts();
        this.streams = new Streams(this.topology, batch, watch);
        this.groups = new Groups(this.topology, this.streams, clock, watch);
        this.dispatches = new Dispatches();
        this.lifecycle = new Lifecycle(this.topology, this.streams, this.groups, this.dispatches, holds, this.commands::add);
        this.slots = this.lifecycle.slots();
    }

    /**
     * @param now when what comes next happened: the slots that become ready are so since then
     */
    public void at(long now)
    {
        this.dispatches.at(now);
    }

    /**
     * Creates the run's first slots: every step outside of a stream, and the first activation of every stream.
     *
     * @return the commands that follow; the slots to run are pulled with {@link #poll(int)}
     */
    public List<Command> start()
    {
        if (this.started)
            throw new IllegalStateException("the run has already started");
        this.started = true;

        this.lifecycle.open(this.topology.flow().order(), Scope.ROOT);
        return this.conclude();
    }

    /**
     * Called when the run has to end: the parts of the flow in which nothing was dispatched yet are skipped, including their
     * accumulators, and the other parts run until they are done.
     *
     * @return the commands that follow
     */
    public List<Command> end()
    {
        this.streams.all().stream().filter(stream -> this.isLeftOut(stream.key().generator())).forEach(OpenStream::abandon);
        for (Slot slot : this.dispatches.ready())
        {
            if (!this.isLeftOut(slot.step()))
                continue;
            this.dispatches.cancel(slot);
            this.slots.end(slot, Ending.ABANDONED);
        }
        return this.conclude();
    }

    private boolean isLeftOut(NodeId step)
    {
        return !this.startedParts.contains(this.parts.get(step));
    }

    /**
     * Applies one event about a slot in flight.
     *
     * @return the commands that follow; the slots to run are pulled with {@link #poll(int)}
     * @throws IllegalStateException if the slot isn't in flight, or the event contradicts the slot's step
     */
    public List<Command> apply(Event event)
    {
        if (!this.dispatches.land(event.slot()))
            throw new IllegalStateException("no dispatch of " + event.slot() + " is in flight: " + event);

        switch (event) {
            case Event.Ended(var slot, var ending) when this.topology.isActivation(slot) -> {
                if (ending == Ending.COMPLETED)
                    throw new IllegalStateException("activation " + slot + " completed without saying what it generated");
                /* Its supplier interrupted: the stream doesn't start */
                this.slots.end(slot, ending);
            }
            case Event.Ended(var slot, var ending) when ending == Ending.COMPLETED -> this.complete(slot, null);
            case Event.Ended(var slot, var ending) -> this.slots.end(slot, ending);
            /* The branch has to start first: ending the step that failed blocks all of its branches that haven't started yet */
            case Event.Caught(var slot, var start) -> {
                this.complete(new Slot(start, slot.scope()), null);
                this.slots.end(slot, Ending.INTERRUPTED);
            }
            case Event.Keyed(var slot, var key) -> this.complete(slot, key);
            /* Its value counts once the items before it have their times, if anything relates to its stream */
            case Event.Timed(var slot, var time) -> this.groups.itemOf(slot).ifPresentOrElse(
                item -> this.streams.tell(slot, item, Optional.of(time)),
                () -> this.complete(slot, null)
            );
            case Event.Activated(var slot, var next, var lane) -> this.activated(slot, next, lane);
            case Event.Folded(var slot) -> this.lifecycle.added(slot);
            case Event.Closed(var holder) -> this.lifecycle.closed(holder);
        }
        return this.conclude();
    }

    /**
     * Hands out ready slots, oldest first. Each one is in flight until an event about it is applied.
     *
     * @param capacity how many slots the caller can take now
     */
    public List<Command.Dispatch> poll(int capacity)
    {
        List<Command.Dispatch> polled = new ArrayList<>();
        while (polled.size() < capacity && this.dispatches.isAnyReady())
        {
            var next = this.dispatches.next();
            var slot = next.slot();
            this.startedParts.add(this.parts.get(slot.step()));
            if (this.topology.isActivation(slot))
                this.groups.of(StreamKey.of(slot)).ifPresent(group -> group.reading(slot.step()));
            polled.add(new Command.Dispatch(slot, this.reads(slot), next.since()));
        }
        return polled;
    }

    private Command.Reads reads(Slot slot)
    {
        return switch (this.topology.stepOf(slot)) {
            case Step.Accumulate _ -> this.streams.get(this.topology.accumulatedBy(slot)).accumulatedBy(slot);
            case Step.CombineWithin combine -> new Command.Reads.Kept(this.groups.readBy(slot), combine.taken());
            case Step.Match _, Step.AccumulateWindow _ -> this.streams.get((Scope.Item) slot.scope()).takeMadeFrom();
            default -> NOTHING;
        };
    }

    public Status status()
    {
        if (this.dispatches.isAnyInFlight() || this.dispatches.isAnyReady())
            return Status.RUNNING;
        /* The end-of-run check: every stream closing means every item closed too */
        return this.slots.isAllEnded() && this.streams.isAllClosed() ? Status.FINISHED : Status.STALLED;
    }

    /**
     * @return what a stalled run still waits for; empty unless {@link #status()} is {@link Status#STALLED}
     */
    public Optional<String> stall()
    {
        if (this.status() != Status.STALLED)
            return Optional.empty();

        List<String> lines = new ArrayList<>(this.slots.waiting());
        lines.addAll(this.streams.unclosed());
        lines.add(this.slots.toString());
        return Optional.of("run stalled:\n  " + String.join("\n  ", lines));
    }

    /**
     * @return how the slot ended, while its state is kept: for a root slot, or a slot of an open item
     */
    public Optional<Ending> ending(Slot slot)
    {
        return this.slots.ending(slot);
    }

    /**
     * An activation ended: an item takes the stream's next index and opens, a skip leaves the index to the next
     * activation, which is then the same slot again, and an end exhausts the stream.
     */
    private void activated(Slot slot, Event.Yield next, Optional<Object> lane)
    {
        if (!(slot.scope() instanceof Scope.Item scope && this.topology.isActivation(slot)))
            throw new IllegalStateException("only a generator activation generates, not " + slot);

        var generator = slot.step();
        var stream = this.streams.get(StreamKey.of(scope));
        var group = this.groups.of(stream.key());
        switch (next) {
            case ITEM -> stream.yielded();
            case SKIP -> group.ifPresent(related -> related.skipped(generator));
            case END -> {
                stream.exhaust();
                group.ifPresent(related -> related.ended(generator));
            }
            case STOP -> {
                stream.exhaust();
                group.ifPresent(related -> related.stopped(generator));
            }
            case RESTART -> group.ifPresentOrElse(related -> related.restart(generator), stream::startOver);
        }
        this.slots.end(slot, Ending.COMPLETED);
        if (next == Event.Yield.ITEM)
        {
            var item = group.map(related -> related.generated(generator, lane));
            this.lifecycle.openItem(stream, scope, item, lane);
        }
    }

    /**
     * A step ran, and has a value.
     *
     * @param key the value, if it's the key of its item
     */
    private void complete(Slot slot, Object key)
    {
        int windows = this.groups.arrived(slot, key);
        if (windows > 0)
        {
            var value = this.topology.stepOf(slot) instanceof Step.ItemKey(_, _, var input) ? new Slot(input, slot.scope()) : slot;
            this.commands.add(new Command.ValueHeld(value, windows));
        }
        this.slots.end(slot, Ending.COMPLETED);

        Optional.ofNullable(this.topology.flow().stops().get(slot.step())).map(StreamKey::ofRoot).ifPresent(stream ->
            this.groups.of(stream).ifPresentOrElse(group -> group.stop(stream.generator()), () -> this.lifecycle.stop(this.streams.get(stream)))
        );
    }

    private List<Command> conclude()
    {
        this.settle();
        var result = List.copyOf(this.commands);
        this.commands.clear();
        return result;
    }

    /**
     * Goes on with each stream an event touched, then with those related to them, until nothing more follows. Closing a
     * nested stream may close the item that started it, which touches that item's stream in turn.
     */
    private void settle()
    {
        boolean moved = true;
        while (moved)
        {
            while (this.streams.isAnyTouched())
            {
                var stream = this.streams.nextTouched();
                this.tellTimes(stream);
                this.lifecycle.goOn(stream);
            }
            moved = false;
            for (StreamGroup group : this.groups.open())
                moved |= this.follow(group);
            var restarted = this.groups.restartDrained();
            this.commands.addAll(restarted);
            moved |= !restarted.isEmpty();
        }
        this.groups.finishOver();
    }

    private void tellTimes(OpenStream stream)
    {
        for (var told = stream.nextTold(); told.isPresent(); told = stream.nextTold())
        {
            this.groups.timed(told.get());
            if (told.get().time().isPresent())
                this.complete(told.get().slot(), null);
        }
    }

    /**
     * Does what follows, for related streams, from what they were told.
     *
     * @return whether anything did
     */
    private boolean follow(StreamGroup group)
    {
        boolean moved = false;
        for (var change = group.next(); change.isPresent(); change = group.next())
        {
            this.apply(change.get());
            moved = true;
        }
        this.streams.rest();
        for (NodeId generator : group.generators())
        {
            var stream = this.streams.get(StreamKey.ofRoot(generator));
            if (group.isOver(generator) && !stream.isExhausted())
            {
                this.lifecycle.stop(stream);
                moved = true;
            }
            moved |= this.lifecycle.goOn(stream);
        }
        return moved || this.streams.isAnyTouched();
    }

    private void apply(Change change)
    {
        switch (change) {
            case Change.Matched(var item, var left, var right) -> this.queue(item, List.of(left, right), new Command.Reads.Pair(left, right));
            case Change.WindowClosed(var item, var start, var values) -> this.queue(item, values, new Command.Reads.Window(start, values));
            case Change.Resumed(var item, var step) -> this.lifecycle.resume(new Slot(step, item.scope()));
            case Change.Abandoned(var item, var step) -> {
                this.commands.add(new Command.ItemAbandoned(item.scope()));
                this.slots.end(new Slot(step, item.scope()), Ending.ABANDONED);
            }
            case Change.Released(var value, var isDone) -> this.commands.add(new Command.ValueReleased(value, isDone));
        }
    }

    private void queue(RelatedItem item, List<Slot> sources, Command.Reads reads)
    {
        this.commands.add(new Command.ItemDerived(item.scope(), sources));
        this.streams.get(StreamKey.of(item.scope())).queue(new OpenStream.Queued(item, reads));
    }

    public enum Status
    {
        /** Slots are in flight or ready. */
        RUNNING,
        /** Every slot ended, and every stream closed. */
        FINISHED,
        /** Nothing is in flight or ready, and work is left: see {@link #stall()}. */
        STALLED,
    }
}
