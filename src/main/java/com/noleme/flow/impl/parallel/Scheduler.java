package com.noleme.flow.impl.parallel;

import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Requirement;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.model.Unit;
import com.noleme.flow.internal.stream.StreamGroup;

import java.time.Instant;
import java.time.InstantSource;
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
import java.util.function.Predicate;
import java.util.stream.Collectors;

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
 *     A stream has at most {@code maxParallelism} items open, its outstanding activation counting as one.</li>
 *     <li>After a failure, nothing more is dispatched, and events only bring slots back from flight.</li>
 * </ul>
 * Every slot it creates ends exactly once, every item and every stream closes exactly once, and once nothing is in
 * flight, {@link #status()} says whether that held.
 */
final class Scheduler
{
    private final CompiledFlow flow;
    private final int maxConcurrency;
    /* Tells for how long a stream has been quiet */
    private final InstantSource clock;
    /* For each generator, what runs once per item of its stream; its steps, and the generators of the streams it starts */
    private final Map<NodeId, List<Unit>> units = new HashMap<>();
    private final Map<NodeId, List<NodeId>> members = new HashMap<>();
    private final Map<NodeId, List<NodeId>> nested = new HashMap<>();
    /* The steps that wait for another stream than their own to be past their item */
    private final Set<NodeId> waits;
    /* For each stream, those made from its items, directly or not */
    private final Map<NodeId, Set<NodeId>> derived = new HashMap<>();
    /* By generator, the group of each related stream, once it started */
    private final Map<NodeId, StreamGroup> groups = new HashMap<>();
    private final Set<StreamGroup> openGroups = new LinkedHashSet<>();
    /* Root slots, and the slots of open items: a closed item's state goes with it, so state doesn't grow with a stream */
    private final Map<Slot, State> slots = new LinkedHashMap<>();
    private final Map<Slot, List<Slot>> waiters = new HashMap<>();
    private final Map<StreamKey, StreamState> streams = new LinkedHashMap<>();
    private final Deque<Slot> ready = new ArrayDeque<>();
    private final Set<Slot> inFlight = new LinkedHashSet<>();
    /* What the first slot of each item made from others reads, until it's dispatched */
    private final Map<Slot, Command.Reads> reads = new HashMap<>();
    /* What applying one event produced */
    private final List<Command> commands = new ArrayList<>();
    private final SequencedSet<StreamKey> touched = new LinkedHashSet<>();
    private final Set<OpenItem> resting = new LinkedHashSet<>();
    private Optional<Event.Aborted> failure = Optional.empty();
    private final Predicate<Slot> holds;
    private boolean started;
    private long created;
    private long ended;

    private static final State RELEASED = new State.Released();
    private static final Command.Reads NOTHING = new Command.Reads.Nothing();

    /**
     * @param maxConcurrency how many slots may be in flight at once; empty for no cap
     * @param clock tells for how long a stream has been quiet
     * @param holds whether an item or a stream that is over holds something to close, both given as in {@link Command.Close}
     */
    Scheduler(CompiledFlow flow, OptionalInt maxConcurrency, InstantSource clock, Predicate<Slot> holds)
    {
        this.holds = Objects.requireNonNull(holds, "holds cannot be null");
        this.flow = Objects.requireNonNull(flow, "flow cannot be null");
        this.clock = Objects.requireNonNull(clock, "clock cannot be null");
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
            /* A stream made from the items of others comes after them */
            for (NodeId source : this.sources(segment.generator()))
                this.derived.forEach((stream, made) -> {
                    if (stream.equals(source) || made.contains(source))
                        made.add(segment.generator());
                });
            this.derived.put(segment.generator(), new LinkedHashSet<>());
        });
        this.waits = flow.requirements().entrySet().stream()
            .filter(step -> step.getValue().stream().anyMatch(requirement -> requirement instanceof Requirement.Passed))
            .map(Map.Entry::getKey)
            .collect(Collectors.toUnmodifiableSet())
        ;
    }

    /**
     * Creates the run's first slots: every step outside of a stream, and the first activation of every stream.
     *
     * @return the commands that follow; the slots to run are pulled with {@link #poll(int)}
     */
    List<Command> start()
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
    List<Command> apply(Event event)
    {
        if (!this.inFlight.remove(event.slot()))
            throw new IllegalStateException("no dispatch of " + event.slot() + " is in flight: " + event);

        switch (event) {
            case Event.Aborted aborted -> this.fail(aborted);
            /* Draining after a failure: slots come back from flight, and nothing else changes */
            case Event _ when this.failure.isPresent() -> {}
            case Event.Ended(var slot, var ending) when this.isActivation(slot) -> {
                if (ending == Ending.COMPLETED)
                    throw new IllegalStateException("activation " + slot + " completed without saying what it generated");
                /* Its supplier interrupted: the stream doesn't start */
                this.end(slot, ending);
            }
            case Event.Ended(var slot, var ending) when ending == Ending.COMPLETED -> this.complete(slot, null);
            case Event.Ended(var slot, var ending) -> this.end(slot, ending);
            case Event.Keyed(var slot, var key) -> this.complete(slot, key);
            case Event.Timed(var slot, var time) -> {
                var item = this.relatedItem(slot);
                /* Nothing relates to its stream */
                if (item.isEmpty())
                    this.complete(slot, null);
                else
                    this.told(slot, item.get(), Optional.of(time));
            }
            case Event.Activated(var slot, var next) -> this.activated(slot, next);
            case Event.Closed(var holder) -> this.closed(holder);
        }
        return this.conclude();
    }

    /**
     * Hands out ready slots, oldest first, within the global cap and the caller's capacity. Each one is in flight until
     * an event about it is applied. Nothing is handed out after a failure.
     *
     * @param capacity how many slots the caller can take now
     */
    List<Command.Dispatch> poll(int capacity)
    {
        if (this.failure.isPresent())
            return List.of();

        int room = Math.min(capacity, this.maxConcurrency - this.inFlight.size());
        List<Command.Dispatch> dispatches = new ArrayList<>();
        while (dispatches.size() < room && !this.ready.isEmpty())
        {
            Slot slot = this.ready.poll();
            this.inFlight.add(slot);
            if (this.isActivation(slot))
                this.groupOf(streamOf(slot)).ifPresent(group -> group.reading(slot.step()));
            dispatches.add(new Command.Dispatch(slot, this.reads(slot)));
        }
        return dispatches;
    }

    Status status()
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
    Optional<Event.Aborted> failure()
    {
        return this.failure;
    }

    /**
     * @return what a stalled run still waits for; empty unless {@link #status()} is {@link Status#STALLED}
     */
    Optional<String> stall()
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
                lines.add("stream " + key.generator() + " in " + key.parent() + " is open, with " + stream.openItems.size() + " open items, " + stream.queued.size() + " to come from other streams" + (stream.exhausted ? "" : ", and more to generate"));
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
        if (!(slot.scope() instanceof Scope.Item scope && this.isActivation(slot)))
            throw new IllegalStateException("only a generator activation generates, not " + slot);

        var key = streamOf(slot);
        var stream = this.streams.get(key);
        var group = this.groupOf(key);
        switch (next) {
            case ITEM -> stream.items++;
            case SKIP -> group.ifPresent(related -> related.skipped(key.generator()));
            case END -> {
                stream.exhausted = true;
                group.ifPresent(related -> related.ended(key.generator()));
            }
            case STOP -> {
                stream.exhausted = true;
                group.ifPresent(related -> related.stopped(key.generator()));
            }
        }
        this.end(slot, Ending.COMPLETED);
        if (next == Event.Yield.ITEM)
            this.openItem(stream, scope, group.map(related -> related.generated(key.generator())));
    }

    /**
     * A step ran, and has a value.
     *
     * @param key the value, if it's the key of its item
     */
    private void complete(Slot slot, Object key)
    {
        this.relatedItem(slot).ifPresent(item -> {
            int windows = this.groups.get(item.scope().generator()).arrived(item, slot.step(), key);
            if (windows > 0)
            {
                var value = this.flow.steps().get(slot.step()) instanceof Step.ItemKey(_, _, var input) ? new Slot(input, slot.scope()) : slot;
                this.commands.add(new Command.ValueHeld(value, windows));
            }
        });
        this.end(slot, Ending.COMPLETED);

        Optional.ofNullable(this.flow.stops().get(slot.step())).map(generator -> new StreamKey(generator, Scope.ROOT)).ifPresent(stream ->
            this.groupOf(stream).ifPresentOrElse(group -> group.stop(stream.generator()), () -> this.stop(stream, this.streams.get(stream)))
        );
    }

    /**
     * An item has its time, or will never have one, which counts once every item before it is in the same case.
     */
    private void told(Slot slot, StreamGroup.Item item, Optional<Instant> time)
    {
        var key = new StreamKey(item.scope().generator(), Scope.ROOT);
        this.streams.get(key).times.put(item.scope().index(), new Told(slot, item, time));
        this.touched.add(key);
    }

    private void tellTimes(StreamKey key, StreamState stream)
    {
        for (var told = stream.times.remove(stream.told); told != null; told = stream.times.remove(stream.told))
        {
            stream.told++;
            this.groups.get(key.generator()).timed(told.item(), told.time());
            if (told.time().isPresent())
                this.complete(told.slot(), null);
        }
    }

    private void fail(Event.Aborted aborted)
    {
        /* An Error wins over any exception, otherwise the first failure wins */
        if (this.failure.isEmpty() || (aborted.cause() instanceof Error && !(this.failure.get().cause() instanceof Error)))
            this.failure = Optional.of(aborted);
        if (this.isActivation(aborted.slot()))
            this.streams.get(streamOf(aborted.slot())).activationOutstanding = false;
    }

    /**
     * Creates a slot: blocked or abandoned at once if a value it takes already was, or was interrupted, ready if nothing it
     * requires is left, waiting otherwise.
     */
    private void create(Slot slot)
    {
        if (this.slots.putIfAbsent(slot, new State.Waiting(0)) != null)
            throw new IllegalStateException("slot " + slot + " was created twice");
        this.created++;

        int unmet = 0;
        Optional<Ending> lost = Optional.empty();
        for (Requirement requirement : this.requirements(slot))
        {
            var wait = switch (requirement) {
                case Requirement.SameScope(var step) -> this.await(slot, new Slot(step, waitsIn(slot)));
                case Requirement.Enclosing(var step, var level) -> this.await(slot, new Slot(step, waitsIn(slot).ancestor(level)));
                case Requirement.StreamClosed(_, var generator) -> this.awaitStream(slot, this.stream(generator, waitsIn(slot)));
                /* Its item was made once this was met */
                case Requirement.Matched _, Requirement.WindowClosed _ -> Wait.MET;
                /* Looked at last, once everything else is there */
                case Requirement.Passed _ -> Wait.MET;
            };
            switch (wait) {
                case WAITS -> unmet++;
                case BLOCKS -> lost = Optional.of(lost.orElse(Ending.BLOCKED));
                case ABANDONS -> lost = Optional.of(Ending.ABANDONED);
                case MET -> {}
            }
        }

        if (lost.isPresent())
            this.end(slot, lost.get());
        else if (unmet == 0)
            this.release(slot);
        else
            this.slots.put(slot, new State.Waiting(unmet));
    }

    private Wait await(Slot slot, Slot required)
    {
        /* A slot only waits for an activation when it belongs to the item that activation opened with a value */
        if (this.isActivation(required))
            return Wait.MET;

        return switch (this.slots.get(required)) {
            case State.Ended(var ending) -> switch (ending) {
                case COMPLETED -> Wait.MET;
                case INTERRUPTED, BLOCKED -> Wait.BLOCKS;
                case ABANDONED -> Wait.ABANDONS;
            };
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
            return stream.isAbandoned ? Wait.ABANDONS : Wait.MET;

        stream.waiters.add(slot);
        return Wait.WAITS;
    }

    /**
     * Ends a slot, then the slots its ending blocks or abandons, one at a time.
     */
    private void end(Slot slot, Ending ending)
    {
        /* Once each, even if several of its inputs are lost */
        SequencedSet<Slot> lost = new LinkedHashSet<>();
        this.terminate(slot, ending, lost);
        while (!lost.isEmpty())
            this.terminate(lost.removeFirst(), ending == Ending.ABANDONED ? ending : Ending.BLOCKED, lost);
    }

    /**
     * Records a slot's ending, lets each slot that waits for it go on or queues it in {@code lost}, and counts it in its
     * item or its stream. Closing an item happens here, but going on with a stream only happens in {@link #settle()}.
     */
    private void terminate(Slot slot, Ending ending, Set<Slot> lost)
    {
        switch (this.slots.get(slot)) {
            case null -> throw new IllegalStateException("slot " + slot + " ends " + ending + ", but was never created");
            /* Lost through two of its inputs */
            case State.Ended(var previous) when previous.isLost() && ending.isLost() -> {
                return;
            }
            case State.Ended(var previous) -> throw new IllegalStateException("slot " + slot + " ends " + ending + ", but already ended " + previous);
            case State.Released _ -> this.waitingItem(slot).ifPresent(item -> {
                item.running--;
                this.resting.add(item);
            });
            case State.Waiting _ -> {}
        }
        this.slots.put(slot, new State.Ended(ending));
        this.ended++;

        for (Slot waiter : Optional.ofNullable(this.waiters.remove(slot)).orElse(List.of()))
        {
            /* It ended already, or its item closed */
            if (!(this.slots.get(waiter) instanceof State.Waiting(var unmet)))
                continue;

            if (ending != Ending.COMPLETED)
                lost.add(waiter);
            else
                this.meet(waiter, unmet);
        }

        switch (slot.scope()) {
            case Scope.Item _ when this.isActivation(slot) -> {
                var key = streamOf(slot);
                var stream = this.streams.get(key);
                stream.activationOutstanding = false;
                /* It never ran, or its supplier interrupted: the stream never starts, and its first item never opens */
                if (ending != Ending.COMPLETED)
                {
                    stream.exhausted = true;
                    stream.isAbandoned |= ending == Ending.ABANDONED;
                    this.groupOf(key).ifPresent(group -> group.stopped(key.generator()));
                }
                /* The slots of the item it opens are created once it ended, so nothing waits for it */
                this.slots.remove(slot);
                this.touched.add(key);
            }
            case Scope.Item item -> {
                this.relate(slot, ending);
                this.countDown(item, "slot " + slot);
            }
            case Scope.Root _ -> {}
        }
    }

    /**
     * Tells what follows for other streams from a slot of an item, however it ended.
     */
    private void relate(Slot slot, Ending ending)
    {
        var item = this.relatedItem(slot);
        if (item.isPresent())
        {
            var group = this.groups.get(item.get().scope().generator());
            if (ending == Ending.ABANDONED)
                group.abandoned(item.get(), slot.step());
            else
                group.passed(item.get(), slot.step());
            if (ending != Ending.COMPLETED && this.flow.steps().get(slot.step()) instanceof Step.ItemTime)
                this.told(slot, item.get(), Optional.empty());
        }
        /* What accumulates it would only receive a part of it */
        else if (ending == Ending.ABANDONED)
            this.streams.get(streamOf(slot)).isAbandoned = true;
    }

    /**
     * One of an item's units is done: a slot ended, or a stream it started closed. The last one closes the item.
     */
    private void countDown(Scope.Item item, String done)
    {
        var key = new StreamKey(item.generator(), item.parent());
        var stream = this.streams.get(key);
        var open = stream.openItems.get(item.index());
        if (open == null)
            throw new IllegalStateException(done + " ends, but its item " + item + " isn't open");
        if (--open.unfinished == 0)
            this.closeItem(key, stream, open);
    }

    private void meet(Slot slot, int unmet)
    {
        if (unmet == 1)
            this.release(slot);
        else
            this.slots.put(slot, new State.Waiting(unmet - 1));
    }

    /**
     * Nothing a slot requires is left, apart from another stream being past its item.
     */
    private void release(Slot slot)
    {
        if (this.waits.contains(slot.step()))
        {
            var item = this.relatedItem(slot).orElseThrow();
            if (this.groups.get(item.scope().generator()).mustWait(item, slot.step()))
            {
                this.slots.put(slot, new State.Waiting(1));
                var waiting = this.waitingItem(slot).orElseThrow();
                waiting.waiting++;
                this.resting.add(waiting);
                return;
            }
        }
        this.run(slot);
    }

    /**
     * Makes a slot ready, or lets it wait for its item to have a place again.
     */
    private void run(Slot slot)
    {
        this.slots.put(slot, RELEASED);
        var item = this.waitingItem(slot);
        item.ifPresent(waiting -> waiting.running++);
        if (item.isEmpty() || item.get().isPlaced)
        {
            this.ready.add(slot);
            return;
        }

        var key = new StreamKey(item.get().scope.generator(), Scope.ROOT);
        if (item.get().returning.isEmpty())
            this.streams.get(key).returning.add(item.get());
        item.get().returning.add(slot);
        this.touched.add(key);
    }

    /**
     * Opens what runs in a scope, in the order's order: a slot per step, and a stream per segment, with its first
     * activation, unless it's made from the items of others. A stream's state exists before the steps that wait for it to
     * close are created.
     */
    private void open(List<? extends Unit> units, Scope scope)
    {
        for (Unit unit : units)
        {
            switch (unit) {
                case Unit.Single(var step) -> this.create(new Slot(step, scope));
                case Unit.Segment(var generator, _) -> {
                    var key = new StreamKey(generator, scope);
                    var stream = new StreamState(this.maxParallelism(generator));
                    if (this.streams.putIfAbsent(key, stream) != null)
                        throw new IllegalStateException("stream " + generator + " in " + scope + " started twice");
                    if (this.isGenerated(generator))
                        this.activate(key, stream);
                }
                case Unit.Group group -> {
                    var related = new StreamGroup(this.flow, group, this.clock);
                    this.openGroups.add(related);
                    group.segments().forEach(segment -> this.groups.put(segment.generator(), related));
                    this.open(group.segments(), scope);
                }
            }
        }
    }

    /**
     * Opens an item its activation opened. It stays open until each of its slots ended and each stream it starts
     * closed. Each slot's requirements may have ended already: an item whose slots are all blocked at once, and whose
     * streams don't start, closes once its streams are settled.
     *
     * @param related the item in its group, if its stream is in one
     */
    private void openItem(StreamState stream, Scope.Item item, Optional<StreamGroup.Item> related)
    {
        List<Unit> units = this.units.get(item.generator());
        var open = this.place(stream, new OpenItem(item, related, units.size()));

        /* A generator that feeds an accumulator directly */
        if (units.isEmpty())
            this.closeItem(streamOf(item), stream, open);
        this.open(units, item);
    }

    /**
     * Opens an item made from those of other streams, whose first slot makes it.
     */
    private void openItem(StreamState stream, Queued next)
    {
        var item = next.item().scope();
        List<Unit> units = this.units.get(item.generator());
        this.place(stream, new OpenItem(item, Optional.of(next.item()), units.size() + 1));
        stream.items = item.index() + 1;

        var slot = new Slot(item.generator(), item);
        this.reads.put(slot, next.reads());
        this.create(slot);
        this.open(units, item);
    }

    private OpenItem place(StreamState stream, OpenItem item)
    {
        if (stream.openItems.putIfAbsent(item.scope.index(), item) != null)
            throw new IllegalStateException("item " + item.scope + " opened twice");
        stream.places++;
        return item;
    }

    /**
     * Every slot of the item ended: it closes, once what it holds is closed.
     */
    private void closeItem(StreamKey key, StreamState stream, OpenItem open)
    {
        var holder = Slot.of(open.scope);
        if (this.holds.test(holder))
            this.close(holder);
        else
            this.itemClosed(key, stream, open);
    }

    /**
     * It is in flight until what it holds is closed, as any slot that a worker runs.
     */
    private void close(Slot holder)
    {
        this.inFlight.add(holder);
        this.commands.add(new Command.Close(holder));
    }

    private void closed(Slot holder)
    {
        var item = holder.item();
        var key = item.isPresent() ? streamOf(item.get()) : new StreamKey(holder.step(), holder.scope());
        var stream = this.streams.get(key);
        if (item.isPresent())
            this.itemClosed(key, stream, stream.openItems.get(item.get().index()));
        else
            this.streamClosed(key, stream);
    }

    /**
     * Drops the item's state, the streams it started included: they closed already.
     */
    private void itemClosed(StreamKey key, StreamState stream, OpenItem open)
    {
        var item = open.scope;
        if (stream.openItems.remove(item.index()) == null)
            throw new IllegalStateException("item " + item + " closes, but isn't open");
        if (open.isPlaced)
            stream.places--;

        this.slots.remove(new Slot(item.generator(), item));
        for (NodeId step : this.members.get(item.generator()))
            this.slots.remove(new Slot(step, item));
        for (NodeId generator : this.nested.get(item.generator()))
            this.streams.remove(new StreamKey(generator, item));
        this.commands.add(new Command.ItemClosed(item));
        open.related.ifPresent(related -> this.groups.get(item.generator()).closed(related));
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
    private void stop(StreamKey key, StreamState stream)
    {
        stream.exhausted = true;
        this.touched.add(key);

        var activation = activation(key, stream);
        if (stream.activationOutstanding && !this.inFlight.contains(activation))
        {
            this.ready.remove(activation);
            this.end(activation, Ending.BLOCKED);
        }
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
            while (!this.touched.isEmpty())
            {
                var key = this.touched.removeFirst();
                var stream = this.streams.get(key);
                if (stream == null)
                    throw new IllegalStateException("stream " + key.generator() + " in " + key.parent() + " was touched after its item closed");
                this.tellTimes(key, stream);
                this.goOn(key, stream);
            }
            moved = false;
            for (StreamGroup group : this.openGroups)
                moved |= this.follow(group);
        }
        this.openGroups.removeIf(group -> {
            boolean isOver = group.generators().stream().allMatch(generator -> this.streams.get(new StreamKey(generator, Scope.ROOT)).closed);
            if (isOver)
                group.finish();
            return isOver;
        });
    }

    /**
     * Gives a stream's places to its items that waited for another stream, then to those made from other streams' items, then
     * to its next activation, or closes it once it's done. The only place that does any of it, so that nothing happens
     * twice for one event.
     *
     * @return whether anything happened
     */
    private boolean goOn(StreamKey key, StreamState stream)
    {
        if (stream.closed || stream.closing)
            return false;

        boolean moved = false;
        while (stream.hasPlace() && !stream.returning.isEmpty())
        {
            var item = stream.returning.poll();
            item.isPlaced = true;
            stream.places++;
            this.ready.addAll(item.returning);
            item.returning.clear();
            moved = true;
        }
        while (stream.hasPlace() && !stream.queued.isEmpty() && !this.isBacklogged(key))
        {
            this.openItem(stream, stream.queued.poll());
            moved = true;
        }
        if (stream.activationOutstanding)
            return moved;

        if (stream.exhausted && stream.openItems.isEmpty() && stream.queued.isEmpty())
        {
            this.closeStream(key, stream);
            return true;
        }
        if (stream.exhausted || !stream.hasPlace() || !this.isGenerated(key.generator()) || this.isBacklogged(key) || this.isHeldBack(key))
            return moved;
        this.activate(key, stream);
        return true;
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
            moved = true;
            switch (change.get()) {
                case StreamGroup.Change.Matched(var item, var left, var right) -> this.queue(item, List.of(left, right), new Command.Reads.Pair(left, right));
                case StreamGroup.Change.WindowClosed(var item, var start, var values) -> this.queue(item, values, new Command.Reads.Window(start, values));
                case StreamGroup.Change.Resumed(var item, var step) -> {
                    var slot = new Slot(step, item.scope());
                    this.waitingItem(slot).orElseThrow().waiting--;
                    this.run(slot);
                }
                case StreamGroup.Change.Abandoned(var item, var step) -> {
                    var slot = new Slot(step, item.scope());
                    this.waitingItem(slot).orElseThrow().waiting--;
                    this.commands.add(new Command.ItemAbandoned(item.scope()));
                    this.end(slot, Ending.ABANDONED);
                }
                case StreamGroup.Change.LetGo(var value) -> this.commands.add(new Command.ValueReleased(value, true));
                case StreamGroup.Change.Dropped(var value) -> this.commands.add(new Command.ValueReleased(value, false));
            }
        }
        this.rest();
        for (NodeId generator : group.generators())
        {
            var key = new StreamKey(generator, Scope.ROOT);
            var stream = this.streams.get(key);
            if (group.isOver(generator) && !stream.exhausted)
            {
                this.stop(key, stream);
                moved = true;
            }
            moved |= this.goOn(key, stream);
        }
        return moved || !this.touched.isEmpty();
    }

    private void queue(StreamGroup.Item item, List<Slot> sources, Command.Reads reads)
    {
        this.commands.add(new Command.ItemDerived(item.scope(), sources));
        this.streams.get(new StreamKey(item.scope().generator(), Scope.ROOT)).queued.add(new Queued(item, reads));
    }

    /**
     * Takes the place of each item that only waits for other streams.
     */
    private void rest()
    {
        for (OpenItem item : this.resting)
        {
            if (item.running > 0 || item.waiting == 0 || !item.isPlaced)
                continue;
            item.isPlaced = false;
            this.streams.get(streamOf(item.scope)).places--;
        }
        this.resting.clear();
    }

    /**
     * @return whether enough items made from those of the stream already wait for a place in theirs. They get one without
     *         anything more being read
     */
    private boolean isBacklogged(StreamKey key)
    {
        if (!this.groups.containsKey(key.generator()))
            return false;
        for (NodeId generator : this.derived.get(key.generator()))
        {
            var stream = this.streams.get(new StreamKey(generator, Scope.ROOT));
            if (stream.queued.size() >= stream.maxParallelism)
                return true;
        }
        return false;
    }

    private boolean isHeldBack(StreamKey key)
    {
        return this.groupOf(key).filter(group -> group.isHeldBack(key.generator())).isPresent();
    }

    private void closeStream(StreamKey key, StreamState stream)
    {
        if (stream.closed)
            throw new IllegalStateException("stream " + key.generator() + " in " + key.parent() + " closes twice");

        var holder = new Slot(key.generator(), key.parent());
        if (this.holds.test(holder))
        {
            stream.closing = true;
            this.close(holder);
        }
        else
            this.streamClosed(key, stream);
    }

    private void streamClosed(StreamKey key, StreamState stream)
    {
        stream.closed = true;

        this.commands.add(new Command.StreamClosed(key.generator(), key.parent()));
        for (Slot waiter : stream.waiters)
        {
            if (!(this.slots.get(waiter) instanceof State.Waiting(var unmet)))
                continue;

            if (stream.isAbandoned)
                this.end(waiter, Ending.ABANDONED);
            else
                this.meet(waiter, unmet);
        }
        stream.waiters.clear();
        if (key.parent() instanceof Scope.Item item)
            this.countDown(item, "stream " + key.generator());
    }

    private List<Command> conclude()
    {
        if (this.failure.isEmpty())
            this.settle();
        var result = List.copyOf(this.commands);
        this.commands.clear();
        return result;
    }

    private Command.Reads reads(Slot slot)
    {
        return switch (this.flow.steps().get(slot.step())) {
            case Step.Accumulate(_, _, var input) -> new Command.Reads.Items(this.streams.get(this.stream(this.flow.generatorOf(input).orElseThrow(), slot.scope())).items);
            case Step.CombineLatestWithin _ -> {
                var item = this.relatedItem(slot).orElseThrow();
                yield new Command.Reads.Latest(this.groups.get(item.scope().generator()).latest(item, slot.step()));
            }
            case Step.Match _, Step.AccumulateWindow _ -> this.reads.remove(slot);
            default -> NOTHING;
        };
    }

    /**
     * @return the streams whose items make those of the generator's, none if it's read
     */
    private List<NodeId> sources(NodeId generator)
    {
        return switch (this.flow.steps().get(generator)) {
            case Step.Match(_, _, var left, var right, _, _) -> List.of(this.flow.generatorOf(left.value()).orElseThrow(), this.flow.generatorOf(right.value()).orElseThrow());
            case Step.AccumulateWindow(_, _, var input, _) -> List.of(this.flow.generatorOf(input).orElseThrow());
            default -> List.of();
        };
    }

    private int maxParallelism(NodeId generator)
    {
        return switch (this.flow.steps().get(generator)) {
            case Step.Generate(_, _, _, var maxParallelism) -> maxParallelism;
            case Step.Match(_, _, _, _, _, var maxParallelism) -> maxParallelism;
            default -> 1;
        };
    }

    private boolean isGenerated(NodeId generator)
    {
        return this.flow.steps().get(generator) instanceof Step.Generate;
    }

    /**
     * @return the group of a stream, if it's related to others
     */
    private Optional<StreamGroup> groupOf(StreamKey key)
    {
        return key.parent() instanceof Scope.Root ? Optional.ofNullable(this.groups.get(key.generator())) : Optional.empty();
    }

    /**
     * @return the item whose slot it is, if its stream is related to others
     */
    private Optional<StreamGroup.Item> relatedItem(Slot slot)
    {
        return slot.scope() instanceof Scope.Item item && item.parent() instanceof Scope.Root && this.groups.containsKey(item.generator()) && !this.isActivation(slot)
            ? this.streams.get(streamOf(item)).openItems.get(item.index()).related
            : Optional.empty()
        ;
    }

    /**
     * @return the item of the root scope that a slot runs in, itself or in a stream that the item starts, if some steps wait
     *         for other streams
     */
    private Optional<OpenItem> waitingItem(Slot slot)
    {
        if (this.waits.isEmpty() || !(waitsIn(slot) instanceof Scope.Item item))
            return Optional.empty();
        while (item.parent() instanceof Scope.Item parent)
            item = parent;
        return Optional.of(this.streams.get(streamOf(item)).openItems.get(item.index()));
    }

    /**
     * A generator's requirements are met once, before its first activation.
     */
    private List<Requirement> requirements(Slot slot)
    {
        if (slot.scope() instanceof Scope.Item(_, _, var index) && this.isActivation(slot) && index > 0)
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
        return streamOf((Scope.Item) slot.scope());
    }

    private static StreamKey streamOf(Scope.Item item)
    {
        return new StreamKey(item.generator(), item.parent());
    }

    /**
     * The first slot of an item made from those of other streams isn't one: it runs in its item, as any other.
     */
    private boolean isActivation(Slot slot)
    {
        return slot.scope() instanceof Scope.Item item && item.generator().equals(slot.step()) && this.isGenerated(slot.step());
    }

    /**
     * A generator activation waits in the scope its stream runs within, any other slot in its own scope.
     */
    private Scope waitsIn(Slot slot)
    {
        return this.isActivation(slot) ? ((Scope.Item) slot.scope()).parent() : slot.scope();
    }

    enum Status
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
        /* Created, and waiting for that many requirements to end, or for another stream */
        record Waiting(int unmet) implements State {}

        /* Ready, in flight, or both as soon as its item has a place */
        record Released() implements State {}

        record Ended(Ending ending) implements State {}
    }

    private enum Wait { MET, WAITS, BLOCKS, ABANDONS }

    /* An item to be made from those of other streams, once it has a place */
    private record Queued(StreamGroup.Item item, Command.Reads reads) {}

    /* The time of an item, if it has one, and the slot that tells it */
    private record Told(Slot slot, StreamGroup.Item item, Optional<Instant> time) {}

    private static final class OpenItem
    {
        final Scope.Item scope;
        /* The item in its group, if its stream is related to others */
        final Optional<StreamGroup.Item> related;
        /* How many of its slots haven't ended, and of the streams it starts haven't closed */
        int unfinished;
        /* If some steps wait for other streams, how many of its slots do, and how many are released, nested ones included */
        int waiting;
        int running;
        /* Whether it counts against its stream's cap, and what it runs once it does again */
        boolean isPlaced = true;
        final List<Slot> returning = new ArrayList<>();

        OpenItem(Scope.Item scope, Optional<StreamGroup.Item> related, int unfinished)
        {
            this.scope = scope;
            this.related = related;
            this.unfinished = unfinished;
        }
    }

    private static final class StreamState
    {
        final int maxParallelism;
        final Map<Long, OpenItem> openItems = new LinkedHashMap<>();
        /* How many of those count against the cap, and those that wait to do so again */
        int places;
        final Deque<OpenItem> returning = new ArrayDeque<>();
        /* The items that come next, if they're made from those of other streams */
        final Deque<Queued> queued = new ArrayDeque<>();
        /* By index, the times of items whose predecessors don't all have theirs, and the first index without one */
        final Map<Long, Told> times = new HashMap<>();
        long told;
        /* Slots that wait for the stream to close */
        final List<Slot> waiters = new ArrayList<>();
        /* Activations that yielded an item: also the next activation's index */
        long items;
        /* An activation was created, and hasn't ended: activations run one at a time */
        boolean activationOutstanding;
        /* The generator won't generate again */
        boolean exhausted;
        /* Some of its slots were abandoned: what accumulates it is too, unless that's in the root scope */
        boolean isAbandoned;
        /* It is over, and what it holds is being closed */
        boolean closing;
        boolean closed;

        StreamState(int maxParallelism)
        {
            this.maxParallelism = maxParallelism;
        }

        /**
         * An outstanding activation counts as an item.
         */
        boolean hasPlace()
        {
            return this.places + (this.activationOutstanding ? 1 : 0) < this.maxParallelism;
        }
    }
}
