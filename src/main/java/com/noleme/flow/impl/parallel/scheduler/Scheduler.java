package com.noleme.flow.impl.parallel.scheduler;

import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.stream.StreamGroup;
import com.noleme.flow.internal.stream.progress.Change;
import com.noleme.flow.internal.stream.progress.RelatedItem;

import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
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
 *     <li>Ready slots are pulled through {@link #poll(int)}, oldest first, with at most {@code maxConcurrency} in flight.
 *     A stream has at most {@code maxParallelism} items at work, its outstanding activation counting as one.</li>
 *     <li>Items of a stream with the same lane run one at a time, in generation order. One that waits for its turn is open,
 *     and doesn't count as being at work.</li>
 *     <li>After a failure, nothing more is dispatched, and events only bring slots back from flight.</li>
 * </ul>
 * Every slot it creates ends exactly once, every item and every stream closes exactly once, and once nothing is in
 * flight, {@link #status()} says whether that held.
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
    private Optional<Event.Aborted> failure = Optional.empty();
    private boolean started;

    private static final Command.Reads NOTHING = new Command.Reads.Nothing();

    /**
     * @param maxConcurrency how many slots may be in flight at once; empty for no cap
     * @param clock tells for how long a stream has been quiet
     * @param holds whether an item or a stream that is over holds something to close, both given as in {@link Command.Close}
     */
    public Scheduler(CompiledFlow flow, OptionalInt maxConcurrency, InstantSource clock, Predicate<Slot> holds)
    {
        Objects.requireNonNull(holds, "holds cannot be null");
        Objects.requireNonNull(clock, "clock cannot be null");
        Objects.requireNonNull(maxConcurrency, "maxConcurrency cannot be null");
        if (maxConcurrency.isPresent() && maxConcurrency.getAsInt() < 1)
            throw new IllegalArgumentException("maxConcurrency must be at least 1, got " + maxConcurrency.getAsInt());

        this.topology = new Topology(flow);
        this.streams = new Streams(this.topology);
        this.groups = new Groups(this.topology, this.streams, clock);
        this.dispatches = new Dispatches(maxConcurrency.orElse(Integer.MAX_VALUE));
        this.lifecycle = new Lifecycle(this.topology, this.streams, this.groups, this.dispatches, holds, this.commands::add);
        this.slots = this.lifecycle.slots();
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
            case Event.Aborted aborted -> this.fail(aborted);
            /* Draining after a failure: slots come back from flight, and nothing else changes */
            case Event _ when this.failure.isPresent() -> {}
            case Event.Ended(var slot, var ending) when this.topology.isActivation(slot) -> {
                if (ending == Ending.COMPLETED)
                    throw new IllegalStateException("activation " + slot + " completed without saying what it generated");
                /* Its supplier interrupted: the stream doesn't start */
                this.slots.end(slot, ending);
            }
            case Event.Ended(var slot, var ending) when ending == Ending.COMPLETED -> this.complete(slot, null);
            case Event.Ended(var slot, var ending) -> this.slots.end(slot, ending);
            case Event.Keyed(var slot, var key) -> this.complete(slot, key);
            /* Its value counts once the items before it have their times, if anything relates to its stream */
            case Event.Timed(var slot, var time) -> this.groups.itemOf(slot).ifPresentOrElse(
                item -> this.streams.tell(slot, item, Optional.of(time)),
                () -> this.complete(slot, null)
            );
            case Event.Activated(var slot, var next, var lane) -> this.activated(slot, next, lane);
            case Event.Closed(var holder) -> this.lifecycle.closed(holder);
        }
        return this.conclude();
    }

    /**
     * Hands out ready slots, oldest first, within the global cap and the caller's capacity. Each one is in flight until
     * an event about it is applied. Nothing is handed out after a failure.
     *
     * @param capacity how many slots the caller can take now
     */
    public List<Command.Dispatch> poll(int capacity)
    {
        if (this.failure.isPresent())
            return List.of();

        List<Command.Dispatch> polled = new ArrayList<>();
        while (polled.size() < capacity && this.dispatches.hasNext())
        {
            var slot = this.dispatches.next();
            if (this.topology.isActivation(slot))
                this.groups.of(StreamKey.of(slot)).ifPresent(group -> group.reading(slot.step()));
            polled.add(new Command.Dispatch(slot, this.reads(slot)));
        }
        return polled;
    }

    private Command.Reads reads(Slot slot)
    {
        return switch (this.topology.stepOf(slot)) {
            case Step.Accumulate accumulate -> new Command.Reads.Items(this.streams.get(this.topology.accumulatedBy(slot, accumulate)).items());
            case Step.CombineWithin combine -> new Command.Reads.Kept(this.groups.readBy(slot), combine.taken());
            case Step.Match _, Step.AccumulateWindow _ -> this.streams.get((Scope.Item) slot.scope()).takeMadeFrom();
            default -> NOTHING;
        };
    }

    public Status status()
    {
        if (this.failure.isPresent())
            return this.dispatches.isAnyInFlight() ? Status.DRAINING : Status.FINISHED;
        if (this.dispatches.isAnyInFlight() || this.dispatches.isAnyReady())
            return Status.RUNNING;
        /* The end-of-run check: every stream closing means every item closed too */
        return this.slots.isAllEnded() && this.streams.isAllClosed() ? Status.FINISHED : Status.STALLED;
    }

    /**
     * @return the run's failure, if any: the first one applied, unless a later one is an {@link Error}
     */
    public Optional<Event.Aborted> failure()
    {
        return this.failure;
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

    private void fail(Event.Aborted aborted)
    {
        /* An Error wins over any exception, otherwise the first failure wins */
        if (this.failure.isEmpty() || (aborted.cause() instanceof Error && !(this.failure.get().cause() instanceof Error)))
            this.failure = Optional.of(aborted);
        if (this.topology.isActivation(aborted.slot()))
            this.streams.get(StreamKey.of(aborted.slot())).activationEnded();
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
            var item = group.map(related -> related.generated(generator));
            item.ifPresent(related -> related.setLane(lane));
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
        if (this.failure.isEmpty())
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
                this.lifecycle.abandon(new Slot(step, item.scope()));
            }
            case Change.LetGo(var value) -> this.commands.add(new Command.ValueReleased(value, true));
            case Change.Dropped(var value) -> this.commands.add(new Command.ValueReleased(value, false));
        }
    }

    private void queue(RelatedItem item, List<Slot> sources, Command.Reads reads)
    {
        this.commands.add(new Command.ItemDerived(item.scope(), sources));
        this.streams.get(StreamKey.of(item.scope())).queue(new OpenStream.Queued(item, reads));
    }

    public enum Status
    {
        /** Slots are in flight or ready, and nothing failed. */
        RUNNING,
        /** A slot failed, and others are still in flight: their events change nothing but bring them back. */
        DRAINING,
        /** Nothing is in flight: every slot ended and every stream closed, or the run failed, see {@link #failure()}. */
        FINISHED,
        /** Nothing failed, nothing is in flight or ready, and work is left: see {@link #stall()}. */
        STALLED,
    }
}
