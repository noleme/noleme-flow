package com.noleme.flow.impl.parallel.scheduler;

import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.model.Unit;
import com.noleme.flow.internal.stream.progress.RelatedItem;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * Opens the streams of a run and their items, and closes each once nothing in it is left to run.
 * <p>
 * Closing an item happens as soon as its last slot ends, but going on with a stream only happens in {@link #goOn}, so that
 * nothing happens twice for one event.
 */
final class Lifecycle implements Slots.Listener
{
    private final Topology topology;
    private final Streams streams;
    private final Groups groups;
    private final Slots slots;
    private final Dispatches dispatches;
    private final Predicate<Slot> holds;
    private final Consumer<Command> commands;

    /**
     * @param holds whether an item or a stream that is over holds something to close
     * @param commands takes what the loop has to do
     */
    Lifecycle(Topology topology, Streams streams, Groups groups, Dispatches dispatches, Predicate<Slot> holds, Consumer<Command> commands)
    {
        this.topology = topology;
        this.streams = streams;
        this.groups = groups;
        this.slots = new Slots(topology, streams, this);
        this.dispatches = dispatches;
        this.holds = holds;
        this.commands = commands;
    }

    Slots slots()
    {
        return this.slots;
    }

    @Override
    public void isMet(Slot slot)
    {
        var branches = this.topology.branchesOf(slot);
        if (!branches.isEmpty() && branches.stream().noneMatch(start -> this.slots.ending(start).equals(Optional.of(Ending.COMPLETED))))
            this.slots.end(slot, Ending.BLOCKED);
        else if (this.mustWait(slot, false))
            this.slots.hold(slot);
        else
            this.run(slot);
    }

    @Override
    public boolean mustWaitToSkip(Slot slot)
    {
        return this.mustWait(slot, true);
    }

    private boolean mustWait(Slot slot, boolean isSkipped)
    {
        boolean mustWait = this.groups.mustWait(slot, isSkipped);
        if (mustWait)
            this.streams.mayRest(this.streams.rootItemOf(slot).orElseThrow());
        return mustWait;
    }

    /**
     * A slot that waited for another stream, or for its turn, doesn't any more.
     */
    void resume(Slot slot)
    {
        if (this.slots.isSkipped(slot))
            this.slots.end(slot, Ending.BLOCKED);
        else
            this.run(slot);
    }

    private void run(Slot slot)
    {
        this.slots.release(slot);
        this.start(slot);
    }

    private void start(Slot slot)
    {
        this.streams.rootItemOf(slot).ifPresent(OpenItem::slotReleased);
        this.dispatch(slot);
    }

    /**
     * An accumulator added a batch, and waits for more.
     */
    void added(Slot slot)
    {
        var stream = this.streams.get(this.topology.accumulatedBy(slot));
        stream.added(slot);
        this.hasRun(slot);
        this.streams.touch(stream.key());
    }

    /**
     * Nothing runs in the slot any more.
     */
    private void hasRun(Slot slot)
    {
        this.streams.rootItemOf(slot).ifPresent(item -> {
            item.slotEnded();
            this.streams.mayRest(item);
        });
    }

    /**
     * Makes a slot ready, or lets it wait for its item to have its turn, and a place.
     */
    private void dispatch(Slot slot)
    {
        var unplaced = this.topology.tellsTime(slot.step()) ? Optional.<OpenItem>empty() : this.streams.unplaced(slot);
        if (unplaced.isEmpty())
        {
            this.dispatches.add(slot);
            return;
        }

        var item = unplaced.get();
        var stream = this.streams.get(StreamKey.of(item.scope()));
        if (item.defer(slot))
            stream.returns(item);
        this.streams.touch(stream.key());
    }

    @Override
    public void hasEnded(Slot slot, Ending ending, boolean wasReleased)
    {
        if (wasReleased)
            this.hasRun(slot);
        if (!(slot.scope() instanceof Scope.Item item))
            return;
        if (this.topology.isActivation(slot))
            this.activationEnded(slot, ending);
        else {
            if (ending == Ending.ABANDONED && this.topology.stepOf(slot) instanceof Step.Accumulate)
                this.commands.accept(new Command.AccumulatorAbandoned(slot, this.streams.get(this.topology.accumulatedBy(slot)).accumulatedBy(slot)));
            this.groups.ended(slot, ending);
            this.finishOne(item, slot);
        }
    }

    private void activationEnded(Slot slot, Ending ending)
    {
        var stream = this.streams.get(StreamKey.of(slot));
        stream.activationEnded();
        /* It never ran, or its supplier interrupted: the stream never starts, and its first item never opens */
        if (ending != Ending.COMPLETED)
        {
            stream.exhaust();
            if (ending == Ending.ABANDONED)
                stream.abandon();
            /* Cancelled only because its group starts over */
            this.groups.of(stream.key()).filter(group -> !(ending == Ending.BLOCKED && group.isRestarting())).ifPresent(group -> group.stopped(slot.step()));
        }
        /* The slots of the item it opens are created once it ended, so nothing waits for it */
        this.slots.forget(slot);
        this.streams.touch(stream.key());
    }

    /**
     * One of an item's units is done: a slot ended, or a stream it started closed. The last one closes the item.
     */
    private void finishOne(Scope.Item item, Object done)
    {
        var stream = this.streams.get(StreamKey.of(item));
        var open = stream.item(item.index()).orElseThrow(() -> new IllegalStateException(done + " ends, but its item " + item + " isn't open"));
        if (open.finishOne())
            this.closeItem(stream, open);
    }

    /**
     * Opens what runs in a scope, in the order's order: a slot per step, and a stream per segment, with its first
     * activation, unless it's made from the items of others. A stream's state exists before the steps that wait for it to
     * close are created.
     */
    void open(List<? extends Unit> units, Scope scope)
    {
        for (Unit unit : units)
        {
            switch (unit) {
                case Unit.Single(var step) -> this.slots.create(new Slot(step, scope));
                case Unit.Segment(var generator, _) -> {
                    var stream = this.streams.open(new StreamKey(generator, scope));
                    if (this.topology.isGenerated(generator))
                        this.slots.create(stream.activate());
                }
                case Unit.Group group -> {
                    this.groups.open(group);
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
     * @param lane its lane, if it has one
     */
    void openItem(OpenStream stream, Scope.Item scope, Optional<RelatedItem> related, Optional<Object> lane)
    {
        var units = this.topology.unitsOf(scope.generator());
        var item = stream.open(new OpenItem(scope, lane, related, Optional.empty(), units.size()));

        /* A generator that feeds an accumulator directly */
        if (units.isEmpty())
            this.closeItem(stream, item);
        this.open(units, scope);
    }

    /**
     * Opens an item made from those of other streams, whose first slot makes it.
     */
    private void openQueued(OpenStream stream)
    {
        var units = this.topology.unitsOf(stream.key().generator());
        var scope = stream.openQueued(units.size() + 1).scope();
        this.slots.create(Slot.of(scope));
        this.open(units, scope);
    }

    /**
     * Gives a stream's places to its items that waited for another stream, or for their turn, then to those made from other streams' items, then
     * to its next activation, or closes it once it's done.
     *
     * @return whether anything happened
     */
    boolean goOn(OpenStream stream)
    {
        if (stream.isOver())
            return false;

        boolean moved = false;
        for (Slot fold : stream.giveBatches())
        {
            this.start(fold);
            moved = true;
        }
        while (stream.hasPlace() && stream.hasReturning())
        {
            stream.placeReturning().forEach(this::dispatch);
            moved = true;
        }
        while (stream.canOpen() && stream.hasQueued() && !this.groups.isBacklogged(stream.key()))
        {
            this.openQueued(stream);
            moved = true;
        }
        if (stream.isActivated())
            return moved;

        /* Its accumulators get what is left once it's over: they have to be done with the batch they have */
        if (stream.isDone() && (stream.isAdding() || this.groups.isRestarting(stream.key())))
            return moved;
        if (stream.isDone() && stream.isStartingOver())
        {
            stream.restarted();
            this.commands.accept(new Command.Restarted(Set.of(new Slot(stream.key().generator(), stream.key().parent())), Set.of()));
        }
        else if (stream.isDone())
        {
            this.closeStream(stream);
            return true;
        }
        if (stream.isExhausted() || !stream.canOpen() || !this.topology.isGenerated(stream.key().generator()) || this.groups.isHeldBack(stream.key()))
            return moved;
        this.slots.create(stream.activate());
        return true;
    }

    /**
     * Keeps a stream of the root scope from generating again. If it has an activation that wasn't dispatched, that one
     * never runs. The stream closes as any other, once its items have.
     */
    void stop(OpenStream stream)
    {
        stream.exhaust();
        this.streams.touch(stream.key());

        var activation = stream.activation();
        if (stream.isActivated() && !this.dispatches.isInFlight(activation))
        {
            this.dispatches.cancel(activation);
            this.slots.end(activation, Ending.BLOCKED);
        }
    }

    /**
     * Every slot of the item ended: it closes, once what it holds is closed.
     */
    private void closeItem(OpenStream stream, OpenItem item)
    {
        var holder = Slot.of(item.scope());
        if (this.holds.test(holder))
            this.close(holder);
        else
            this.itemClosed(stream, item);
    }

    private void closeStream(OpenStream stream)
    {
        var holder = stream.key().holder();
        if (this.holds.test(holder))
        {
            stream.startClosing();
            this.close(holder);
        }
        else
            this.streamClosed(stream);
    }

    private void close(Slot holder)
    {
        this.dispatches.close(holder);
        this.commands.accept(new Command.Close(holder));
    }

    /**
     * What an item or a stream held is closed.
     */
    void closed(Slot holder)
    {
        holder.item().ifPresentOrElse(
            item -> this.itemClosed(this.streams.get(StreamKey.of(item)), this.streams.get(item)),
            () -> this.streamClosed(this.streams.get(new StreamKey(holder.step(), holder.scope())))
        );
    }

    /**
     * Drops the item's state, the streams it started included: they closed already.
     */
    private void itemClosed(OpenStream stream, OpenItem item)
    {
        stream.close(item);

        var scope = item.scope();
        this.slots.forget(Slot.of(scope));
        for (NodeId step : this.topology.stepsOf(scope.generator()))
            this.slots.forget(new Slot(step, scope));
        for (NodeId generator : this.topology.startedBy(scope.generator()))
            this.streams.forget(new StreamKey(generator, scope));
        this.commands.accept(new Command.ItemClosed(scope));
        this.groups.closed(item);
        this.streams.touch(stream.key());
    }

    private void streamClosed(OpenStream stream)
    {
        var key = stream.key();
        var waiters = stream.close();
        this.commands.accept(new Command.StreamClosed(key.generator(), key.parent()));
        this.slots.streamClosed(waiters, stream.isAbandoned());
        if (key.parent() instanceof Scope.Item item)
            this.finishOne(item, key);
    }
}
