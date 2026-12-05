package com.noleme.flow.internal;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.SequencedSet;
import java.util.Set;

/**
 * Decides what the parallel runtime runs, and when. It owns the state of one run, applies one {@link Event} at a time,
 * and answers with {@link Command}s. It has no threads, and never sees a value, an actor or an executor, so any order of
 * events can be replayed in a test, and the slots it dispatches can run anywhere.
 * <ul>
 *     <li>A slot waits until each of its requirements ended, then becomes ready. A requirement that ended without
 *     completing blocks the slot instead, and the blocking spreads to the slots that wait for it. A requirement on
 *     another stream is met by that stream's closing.</li>
 *     <li>A stream's activations run one at a time, in order. Each one that generates a value opens an item, whose slots
 *     are created at once. An item closes when all of its slots ended. A stream closes when its generator is done and
 *     none of its items is open: its accumulators run then, even when it generated nothing.</li>
 *     <li>A stream may be stopped before its generator is done: by a step that ends it, or, if it only serves other
 *     streams, once those have closed. Its generator isn't activated again. An activation in flight goes on, as does
 *     the item it may open.</li>
 *     <li>Ready slots are pulled through {@link #poll(int)}, oldest first, with at most {@code maxConcurrency} in flight.
 *     A stream has at most {@code maxParallelism} items open, its outstanding activation counting as one.</li>
 *     <li>After a failure, nothing more is dispatched, and events only bring slots back from flight.</li>
 * </ul>
 * Every slot it creates ends exactly once, every item and every stream closes exactly once, and once nothing is in
 * flight, {@link #status()} says whether that held.
 */
public final class Scheduler
{
    private final CompiledFlow flow;
    private final int maxConcurrency;
    /* For each generator, what runs once per item of its stream; its steps, and the generators of the streams it starts */
    private final Map<NodeId, List<Unit>> units = new HashMap<>();
    private final Map<NodeId, List<NodeId>> members = new HashMap<>();
    private final Map<NodeId, List<NodeId>> nested = new HashMap<>();
    /* Root slots, and the slots of open items: a closed item's state goes with it, so state doesn't grow with a stream */
    private final Map<Slot, State> slots = new LinkedHashMap<>();
    private final Map<Slot, List<Slot>> waiters = new HashMap<>();
    private final Map<StreamKey, StreamState> streams = new LinkedHashMap<>();
    private final Deque<Slot> ready = new ArrayDeque<>();
    private final Set<Slot> inFlight = new LinkedHashSet<>();
    /* What applying one event produced */
    private final List<Command> commands = new ArrayList<>();
    private final SequencedSet<StreamKey> touched = new LinkedHashSet<>();
    private Optional<Event.Aborted> failure = Optional.empty();
    private boolean started;
    private long created;
    private long ended;

    private static final State RELEASED = new State.Released();

    /**
     * @param maxConcurrency how many slots may be in flight at once; empty for no cap
     */
    public Scheduler(CompiledFlow flow, OptionalInt maxConcurrency)
    {
        this.flow = Objects.requireNonNull(flow, "flow cannot be null");
        Objects.requireNonNull(maxConcurrency, "maxConcurrency cannot be null");
        if (maxConcurrency.isPresent() && maxConcurrency.getAsInt() < 1)
            throw new IllegalArgumentException("maxConcurrency must be at least 1, got " + maxConcurrency.getAsInt());

        this.maxConcurrency = maxConcurrency.orElse(Integer.MAX_VALUE);
        Unit.segments(flow.order()).forEach(segment -> {
            this.units.put(segment.generator(), segment.units());
            this.members.put(segment.generator(), segment.steps());
            this.nested.put(segment.generator(), segment.units().stream()
                .<NodeId>mapMulti((unit, generators) -> {
                    if (unit instanceof Unit.Segment(var generator, _))
                        generators.accept(generator);
                })
                .toList()
            );
        });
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

        this.open(this.flow.order(), Scope.ROOT);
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
        if (!this.inFlight.remove(event.slot()))
            throw new IllegalStateException("no dispatch of " + event.slot() + " is in flight: " + event);

        switch (event) {
            case Event.Aborted aborted -> this.fail(aborted);
            /* Draining after a failure: slots come back from flight, and nothing else changes */
            case Event _ when this.failure.isPresent() -> {}
            case Event.Ended(var slot, var ending) when isActivation(slot) -> {
                if (ending == Ending.COMPLETED)
                    throw new IllegalStateException("activation " + slot + " completed without saying what it generated");
                /* Its supplier interrupted: the stream doesn't start */
                this.streams.get(streamOf(slot)).exhausted = true;
                this.end(slot, ending);
            }
            case Event.Ended(var slot, var ending) -> {
                this.end(slot, ending);
                if (ending == Ending.COMPLETED && this.flow.stops().containsKey(slot.step()))
                    this.stop(this.flow.stops().get(slot.step()));
            }
            case Event.Activated(var slot, var next) -> this.activated(slot, next);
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

        int room = Math.min(capacity, this.maxConcurrency - this.inFlight.size());
        List<Command.Dispatch> dispatches = new ArrayList<>();
        while (dispatches.size() < room && !this.ready.isEmpty())
        {
            Slot slot = this.ready.poll();
            this.inFlight.add(slot);
            dispatches.add(new Command.Dispatch(slot, this.items(slot)));
        }
        return dispatches;
    }

    public Status status()
    {
        if (this.failure.isPresent())
            return this.inFlight.isEmpty() ? Status.FINISHED : Status.DRAINING;
        if (!this.inFlight.isEmpty() || !this.ready.isEmpty())
            return Status.RUNNING;
        /* The end-of-run check: every stream closing means every item closed too */
        return this.created == this.ended && this.streams.values().stream().allMatch(s -> s.closed)
            ? Status.FINISHED
            : Status.STALLED
        ;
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

        List<String> lines = new ArrayList<>();
        this.slots.forEach((slot, state) -> {
            if (state instanceof State.Waiting(var unmet))
                lines.add(slot + " waits for " + unmet + " of " + this.requirements(slot));
        });
        this.streams.forEach((key, stream) -> {
            if (!stream.closed)
                lines.add("stream " + key.generator() + " in " + key.parent() + " is open, with " + stream.openItems.size() + " open items" + (stream.exhausted ? "" : ", and more to generate"));
        });
        lines.add((this.created - this.ended) + " of " + this.created + " slots never ended");
        return Optional.of("run stalled:\n  " + String.join("\n  ", lines));
    }

    /**
     * @return how the slot ended, while its state is kept: for a root slot, or a slot of an open item
     */
    Optional<Ending> ending(Slot slot)
    {
        return this.slots.get(slot) instanceof State.Ended(var ending) ? Optional.of(ending) : Optional.empty();
    }

    /**
     * An activation ended: an item takes the stream's next index and opens, a skip leaves the index to the next
     * activation, which is then the same slot again, and an end exhausts the stream.
     */
    private void activated(Slot slot, Event.Yield next)
    {
        if (!(slot.scope() instanceof Scope.Item scope && isActivation(slot)))
            throw new IllegalStateException("only a generator activation generates, not " + slot);

        var key = streamOf(slot);
        var stream = this.streams.get(key);
        switch (next) {
            case ITEM -> stream.items++;
            case SKIP -> {}
            case END -> stream.exhausted = true;
        }
        this.end(slot, Ending.COMPLETED);
        if (next == Event.Yield.ITEM)
            this.openItem(key, stream, scope);
    }

    private void fail(Event.Aborted aborted)
    {
        /* An Error wins over any exception, otherwise the first failure wins */
        if (this.failure.isEmpty() || (aborted.cause() instanceof Error && !(this.failure.get().cause() instanceof Error)))
            this.failure = Optional.of(aborted);
        if (isActivation(aborted.slot()))
            this.streams.get(streamOf(aborted.slot())).activationOutstanding = false;
    }

    /**
     * Creates a slot: blocked at once if a value it takes already ended without completing, ready if nothing it requires
     * is left, waiting otherwise.
     */
    private void create(Slot slot)
    {
        if (this.slots.putIfAbsent(slot, new State.Waiting(0)) != null)
            throw new IllegalStateException("slot " + slot + " was created twice");
        this.created++;

        int unmet = 0;
        boolean blocked = false;
        for (Requirement requirement : this.requirements(slot))
        {
            var wait = switch (requirement) {
                case Requirement.SameScope(var step) -> this.await(slot, new Slot(step, waitsIn(slot)));
                case Requirement.Enclosing(var step, var level) -> this.await(slot, new Slot(step, waitsIn(slot).ancestor(level)));
                case Requirement.StreamClosed(_, var generator) -> this.awaitStream(slot, this.stream(generator, waitsIn(slot)));
                /* shortcut: the runtime rejects these flows, replace once it runs timed streams */
                case Requirement.Matched _, Requirement.WindowClosed _, Requirement.Passed _ -> throw new IllegalStateException("Timed streams aren't supported by this runtime");
            };
            switch (wait) {
                case WAITS -> unmet++;
                case BLOCKS -> blocked = true;
                case MET -> {}
            }
        }

        if (blocked)
            this.end(slot, Ending.BLOCKED);
        else if (unmet == 0)
            this.release(slot);
        else
            this.slots.put(slot, new State.Waiting(unmet));
    }

    private Wait await(Slot slot, Slot required)
    {
        /* A slot only waits for an activation when it belongs to the item that activation opened with a value */
        if (isActivation(required))
            return Wait.MET;

        return switch (this.slots.get(required)) {
            case State.Ended(var ending) when ending != Ending.COMPLETED -> Wait.BLOCKS;
            case State.Ended _ -> Wait.MET;
            case null, default -> {
                this.waiters.computeIfAbsent(required, _ -> new ArrayList<>()).add(slot);
                yield Wait.WAITS;
            }
        };
    }

    private Wait awaitStream(Slot slot, StreamKey key)
    {
        var stream = this.streams.get(key);
        if (stream.closed)
            return Wait.MET;

        stream.waiters.add(slot);
        return Wait.WAITS;
    }

    /**
     * Ends a slot, then the slots its ending blocks, one at a time.
     */
    private void end(Slot slot, Ending ending)
    {
        Deque<Slot> blocked = new ArrayDeque<>();
        this.terminate(slot, ending, blocked);
        while (!blocked.isEmpty())
            this.terminate(blocked.poll(), Ending.BLOCKED, blocked);
    }

    /**
     * Records a slot's ending, lets each slot that waits for it go on or queues it to be blocked, and counts it in its
     * item or its stream. Closing an item happens here, but going on with a stream only happens in {@link #settle()}.
     */
    private void terminate(Slot slot, Ending ending, Deque<Slot> blocked)
    {
        switch (this.slots.get(slot)) {
            case null -> throw new IllegalStateException("slot " + slot + " ends " + ending + ", but was never created");
            /* Blocked through two of its inputs */
            case State.Ended(var previous) when previous == Ending.BLOCKED && ending == Ending.BLOCKED -> {
                return;
            }
            case State.Ended(var previous) -> throw new IllegalStateException("slot " + slot + " ends " + ending + ", but already ended " + previous);
            default -> {}
        }
        this.slots.put(slot, new State.Ended(ending));
        this.ended++;

        for (Slot waiter : Optional.ofNullable(this.waiters.remove(slot)).orElse(List.of()))
        {
            /* Not waiting anymore: it ended already, or its item closed */
            if (!(this.slots.get(waiter) instanceof State.Waiting(var unmet)))
                continue;

            if (ending != Ending.COMPLETED)
                blocked.add(waiter);
            else
                this.meet(waiter, unmet);
        }

        switch (slot.scope()) {
            case Scope.Item _ when isActivation(slot) -> {
                var stream = this.streams.get(streamOf(slot));
                stream.activationOutstanding = false;
                /* It never ran: the stream never starts, and its first item never opens */
                if (ending == Ending.BLOCKED)
                    stream.exhausted = true;
                /* The slots of the item it opens are created once it ended, so nothing waits for it */
                this.slots.remove(slot);
                this.touched.add(streamOf(slot));
            }
            case Scope.Item item -> this.countDown(item, "slot " + slot);
            case Scope.Root _ -> {}
        }
    }

    /**
     * One of an item's units is done: a slot ended, or a stream it started closed. The last one closes the item.
     */
    private void countDown(Scope.Item item, String done)
    {
        var key = new StreamKey(item.generator(), item.parent());
        var stream = this.streams.get(key);
        Integer unfinished = stream.openItems.get(item.index());
        if (unfinished == null)
            throw new IllegalStateException(done + " ends, but its item " + item + " isn't open");
        if (unfinished == 1)
            this.closeItem(key, stream, item);
        else
            stream.openItems.put(item.index(), unfinished - 1);
    }

    private void meet(Slot slot, int unmet)
    {
        if (unmet == 1)
            this.release(slot);
        else
            this.slots.put(slot, new State.Waiting(unmet - 1));
    }

    private void release(Slot slot)
    {
        this.slots.put(slot, RELEASED);
        this.ready.add(slot);
    }

    /**
     * Opens what runs in a scope, in the order's order: a slot per step, and a stream per segment, with its first
     * activation. A stream's state exists before the steps that wait for it to close are created.
     */
    private void open(List<? extends Unit> units, Scope scope)
    {
        for (Unit unit : units)
        {
            switch (unit) {
                case Unit.Single(var step) -> this.create(new Slot(step, scope));
                case Unit.Segment(var generator, _) -> {
                    var key = new StreamKey(generator, scope);
                    var stream = new StreamState(((Step.Generate) this.flow.steps().get(generator)).maxParallelism());
                    if (this.streams.putIfAbsent(key, stream) != null)
                        throw new IllegalStateException("stream " + generator + " in " + scope + " started twice");
                    this.activate(key, stream);
                }
                case Unit.Group(var segments) -> this.open(segments, scope);
            }
        }
    }

    /**
     * Opens an item its activation opened. It stays open until each of its slots ended and each stream it starts
     * closed. Each slot's requirements may have ended already: an item whose slots are all blocked at once, and whose
     * streams don't start, closes once its streams are settled.
     */
    private void openItem(StreamKey key, StreamState stream, Scope.Item item)
    {
        List<Unit> units = this.units.get(item.generator());
        if (stream.openItems.putIfAbsent(item.index(), units.size()) != null)
            throw new IllegalStateException("item " + item + " opened twice");

        /* A generator that feeds an accumulator directly */
        if (units.isEmpty())
            this.closeItem(key, stream, item);
        this.open(units, item);
    }

    /**
     * Drops the item's state, the streams it started included: they closed already.
     */
    private void closeItem(StreamKey key, StreamState stream, Scope.Item item)
    {
        if (stream.openItems.remove(item.index()) == null)
            throw new IllegalStateException("item " + item + " closes, but isn't open");

        for (NodeId step : this.members.get(item.generator()))
            this.slots.remove(new Slot(step, item));
        for (NodeId generator : this.nested.get(item.generator()))
            this.streams.remove(new StreamKey(generator, item));
        this.commands.add(new Command.ItemClosed(item));
        this.touched.add(key);
    }

    private void activate(StreamKey key, StreamState stream)
    {
        stream.activationOutstanding = true;
        this.create(activation(key, stream));
    }

    /**
     * Keeps a stream of the root scope from generating again. If it has an activation that wasn't dispatched, that one
     * never runs. The stream closes as any other, once its items have.
     */
    private void stop(NodeId generator)
    {
        var key = new StreamKey(generator, Scope.ROOT);
        var stream = this.streams.get(key);
        stream.exhausted = true;

        var activation = activation(key, stream);
        if (stream.activationOutstanding && !this.inFlight.contains(activation))
        {
            this.ready.remove(activation);
            this.end(activation, Ending.BLOCKED);
        }
    }

    /**
     * Goes on with each stream an event touched, one at a time: its next activation, if its cap allows it, or its
     * closing, once it's done. The only place that does either, so that neither happens twice for one event. Closing a
     * nested stream may close the item that started it, which touches that item's stream in turn.
     */
    private void settle()
    {
        while (!this.touched.isEmpty())
        {
            var key = this.touched.removeFirst();
            var stream = this.streams.get(key);
            if (stream == null)
                throw new IllegalStateException("stream " + key.generator() + " in " + key.parent() + " was touched after its item closed");
            if (stream.activationOutstanding)
                continue;

            if (!stream.exhausted && stream.openItems.size() < stream.maxParallelism)
                this.activate(key, stream);
            else if (stream.exhausted && stream.openItems.isEmpty())
                this.closeStream(key, stream);
        }
    }

    private void closeStream(StreamKey key, StreamState stream)
    {
        if (stream.closed)
            throw new IllegalStateException("stream " + key.generator() + " in " + key.parent() + " closes twice");
        stream.closed = true;

        this.commands.add(new Command.StreamClosed(key.generator(), key.parent()));
        for (Slot waiter : stream.waiters)
        {
            if (this.slots.get(waiter) instanceof State.Waiting(var unmet))
                this.meet(waiter, unmet);
        }
        stream.waiters.clear();
        if (key.parent() instanceof Scope.Item item)
            this.countDown(item, "stream " + key.generator());

        /* What only served this stream may have nothing left to serve */
        this.flow.serves().forEach((other, served) -> {
            if (served.contains(key.generator()) && served.stream().allMatch(s -> this.streams.get(new StreamKey(s, Scope.ROOT)).closed))
                this.stop(other);
        });
    }

    private List<Command> conclude()
    {
        this.settle();
        var result = List.copyOf(this.commands);
        this.commands.clear();
        return result;
    }

    /**
     * For an accumulator, how many items the instance of its stream that runs in its scope generated.
     */
    private long items(Slot slot)
    {
        if (this.flow.steps().get(slot.step()) instanceof Step.Accumulate(_, _, var input))
            return this.streams.get(this.stream(this.flow.generatorOf(input).orElseThrow(), slot.scope())).items;
        return 0;
    }

    /**
     * A generator's requirements are met once, before its first activation.
     */
    private List<Requirement> requirements(Slot slot)
    {
        if (slot.scope() instanceof Scope.Item(_, _, var index) && isActivation(slot) && index > 0)
            return List.of();
        return this.flow.requirements().get(slot.step());
    }

    /**
     * @return the instance of the generator's stream seen from {@code scope}: the one started in the scope among
     *         {@code scope} and those enclosing it that the generator's stream runs within
     */
    private StreamKey stream(NodeId generator, Scope scope)
    {
        return new StreamKey(generator, scope.ancestor(this.flow.enclosingOf(generator)));
    }

    /**
     * @return the stream's next activation, or the one outstanding
     */
    private static Slot activation(StreamKey key, StreamState stream)
    {
        return new Slot(key.generator(), new Scope.Item(key.parent(), key.generator(), stream.items));
    }

    private static StreamKey streamOf(Slot slot)
    {
        var item = (Scope.Item) slot.scope();
        return new StreamKey(item.generator(), item.parent());
    }

    private static boolean isActivation(Slot slot)
    {
        return slot.scope() instanceof Scope.Item item && item.generator().equals(slot.step());
    }

    /**
     * A generator activation waits in the scope its stream runs within, any other slot in its own scope.
     */
    private static Scope waitsIn(Slot slot)
    {
        return isActivation(slot) ? ((Scope.Item) slot.scope()).parent() : slot.scope();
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

    /* One per generator and scope it runs within */
    private record StreamKey(NodeId generator, Scope parent) {}

    private sealed interface State
    {
        /* Created, and waiting for that many requirements to end */
        record Waiting(int unmet) implements State {}

        /* Ready, or in flight */
        record Released() implements State {}

        record Ended(Ending ending) implements State {}
    }

    private enum Wait { MET, WAITS, BLOCKS }

    private static final class StreamState
    {
        final int maxParallelism;
        /* By index, how many of each open item's slots haven't ended */
        final Map<Long, Integer> openItems = new LinkedHashMap<>();
        /* Slots that wait for the stream to close */
        final List<Slot> waiters = new ArrayList<>();
        /* Activations that yielded an item: also the next activation's index */
        long items;
        /* An activation was created, and hasn't ended: activations run one at a time */
        boolean activationOutstanding;
        /* The generator won't generate again */
        boolean exhausted;
        boolean closed;

        StreamState(int maxParallelism)
        {
            this.maxParallelism = maxParallelism;
        }
    }
}
