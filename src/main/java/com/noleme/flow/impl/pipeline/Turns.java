package com.noleme.flow.impl.pipeline;

import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.execution.StepFailure;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.stream.StreamGroup;
import com.noleme.flow.internal.stream.progress.Change;
import com.noleme.flow.internal.stream.progress.RelatedItem;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * The turns that the streams of a group take during a run. Each one activates a generator, and runs the item it generated as
 * far as it goes, along with what follows from it: the matches it completes, the windows that close, and the items that
 * waited for it. An item that waits for another stream is paused, and takes no turn.
 */
final class Turns
{
    private final Layout layout;
    private final Walk walk;
    private StreamGroup group;
    private final int[] generators;
    private final Optional<Predicate<NodeId>> chosen;
    /* The item that runs */
    private RelatedItem item;
    /* What that item doesn't run this time, and which of its steps wait for another stream, or won't run at all */
    private final BitSet skipped = new BitSet();
    private final Set<Integer> waiting = new TreeSet<>();
    private final BitSet abandoned = new BitSet();
    /* The step whose wait is over, -1 if the item runs for the first time */
    private int resumed = -1;
    private final Map<RelatedItem, Paused> paused = new HashMap<>();
    /* Whether the last turn gave an item */
    private boolean hadItem;
    /* For how long the turns that gave an item ran, in nanoseconds, and for each generator, what that has to reach before its
       next turn */
    private long ran = 0;
    private long lastTurnEnd = System.nanoTime();
    private final long[] rests;
    /* A skip that took less didn't wait: the order of turns only depends on the clock for generators that do */
    private static final long A_WAIT = TimeUnit.MILLISECONDS.toNanos(1);

    /**
     * @param chosen if present, whether a stream takes the turn it's offered; otherwise, the one that is behind the others does
     */
    Turns(Layout layout, Walk walk, StreamGroup group, int[] generators, Optional<Predicate<NodeId>> chosen)
    {
        this.layout = layout;
        this.walk = walk;
        this.group = group;
        this.generators = generators;
        this.chosen = chosen;
        this.rests = new long[layout.ids.length];
    }

    /**
     * An item that waits for other streams.
     *
     * @param waiting the steps that do
     * @param abandoned the steps that won't run
     * @param blocked which steps an interruption blocked
     */
    private record Paused(Set<Integer> waiting, BitSet abandoned, boolean[] blocked) {}

    StreamGroup group()
    {
        return this.group;
    }

    /**
     * Runs the streams until each is over. As for a single one, a stream whose generator is blocked doesn't start.
     */
    void run() throws StepFailure
    {
        for (int generator : this.generators)
        {
            if (this.walk.interruptions().isBlocked(generator))
                this.group.stopped(this.layout.ids[generator]);
        }
        this.settle();
        this.takeTurns();
        while (this.group.isRestarting())
        {
            this.group.finish();
            this.walk.generators().restarted(this.group.generators().stream().map(generator -> new Slot(generator, Scope.ROOT)).collect(Collectors.toSet()), this.group.endedBefore());
            this.walk.closeGenerators();
            this.group = this.group.restarted();
            this.settle();
            this.takeTurns();
        }
        this.group.finish();
    }

    private void takeTurns() throws StepFailure
    {
        boolean isAnyOpen = true;
        while (isAnyOpen)
            isAnyOpen = this.offerTurns();
    }

    /**
     * Offers a turn to each stream that is read, and lets go of those that are over.
     *
     * @return whether any stream that is read wasn't over
     */
    private boolean offerTurns() throws StepFailure
    {
        boolean isAnyOpen = false;
        boolean isAnyOffered = false;
        boolean hadAnyItem = false;
        for (int generator : this.generators)
        {
            var id = this.layout.ids[generator];
            if (this.group.isOver(id))
            {
                /* The generators of streams that start over are asked again */
                if (!this.group.isRestarting())
                    this.walk.closeStream(generator, Scope.ROOT);
            }
            /* A stream made from the items of others gets its own from the turns of those */
            else if (this.layout.steps[generator] instanceof Step.Generate)
            {
                isAnyOpen = true;
                if (this.group.isHeldBack(id))
                    continue;
                isAnyOffered = true;
                if (this.chosen.map(turns -> turns.test(id)).orElseGet(() -> this.rests[generator] <= this.ran && this.group.isBehind(id)))
                {
                    this.takeTurn(generator);
                    hadAnyItem |= this.hadItem;
                }
            }
        }
        if (isAnyOpen && !isAnyOffered)
            throw new IllegalStateException("Internal error: each stream is held back by another among " + Arrays.stream(this.generators).mapToObj(generator -> this.layout.ids[generator]).toList());
        /* Those that rest are the only ones that may have something */
        if (!hadAnyItem)
            Arrays.fill(this.rests, 0);
        return isAnyOpen;
    }

    /**
     * Asks a stream for an item. One that waited for nothing made the others wait too: they run for as long before it's asked
     * again.
     */
    private void takeTurn(int generator) throws StepFailure
    {
        this.hadItem = false;
        this.walk.activate(generator, Scope.ROOT);
        this.settle();

        /* Next to nothing happens between two turns: reading the clock once for each is enough */
        long now = System.nanoTime();
        long elapsed = now - this.lastTurnEnd;
        this.lastTurnEnd = now;
        if (this.hadItem)
            this.ran += elapsed;
        else if (elapsed >= A_WAIT)
            this.rests[generator] = this.ran + elapsed;
    }

    /**
     * Does everything that follows from the last turn.
     */
    private void settle() throws StepFailure
    {
        var heap = this.walk.heap();
        for (var change = this.group.next(); change.isPresent(); change = this.group.next())
        {
            switch (change.get()) {
                case Change.Matched(var item, var left, var right) -> this.derive(item, List.of(left, right), Arrays.asList(heap.held(left), heap.held(right)));
                case Change.WindowClosed(var item, var start, var values) -> this.derive(item, values, List.of(start, values.stream().map(heap::held).toList()));
                case Change.Resumed(var item, var step) -> this.resume(item, this.layout.indexOf(step));
                case Change.Abandoned(var item, var step) -> this.abandon(item, this.layout.indexOf(step));
                case Change.Released(var value, var isDone) -> {
                    heap.letGo(value);
                    if (isDone)
                    {
                        this.walk.generators().letGo((Scope.Item) value.scope());
                        this.walk.closeGenerators();
                    }
                }
            }
        }
    }

    /**
     * Runs an item made from those of other streams.
     *
     * @param sources the slots of the values it's made from
     * @param inputs what the actor that makes it takes
     */
    private void derive(RelatedItem item, List<Slot> sources, List<Object> inputs) throws StepFailure
    {
        this.item = item;
        this.walk.generators().derived(item.scope(), sources.stream().map(source -> (Scope.Item) source.scope()).toList());
        this.walk.derive(this.generatorOf(item), item.scope(), inputs);
    }

    /**
     * Runs the steps of an item that waited for others to be past it, and those that come after.
     */
    private void resume(RelatedItem item, int step) throws StepFailure
    {
        var paused = this.paused.remove(item);
        this.walk.watch().itemGoesOn(item.scope().generator());
        int generator = this.generatorOf(item);

        this.item = item;
        this.resumed = step;
        this.waiting.addAll(paused.waiting());
        this.waiting.remove(step);
        this.abandoned.or(paused.abandoned());
        this.walk.interruptions().restore(generator, paused.blocked());
        /* Everything else already ran, or still waits */
        this.skipped.set(generator + 1, this.layout.endOf(generator));
        this.skipped.andNot(this.layout.after[step]);
        this.waiting.forEach(waiting -> this.skipped.or(this.layout.after[waiting]));
        this.skipped.or(this.abandoned);
        this.walk.runItem(generator, item.scope());
        this.resumed = -1;
    }

    /**
     * Gives up on the steps of an item that wait for what won't come. The item is replayed by another run: it isn't done.
     */
    private void abandon(RelatedItem item, int step) throws StepFailure
    {
        var paused = this.paused.get(item);
        paused.waiting().remove(step);
        paused.abandoned().or(this.layout.after[step]);
        this.walk.generators().keep(item.scope());
        this.group.abandoned(item, id -> this.layout.after[step].get(this.layout.indexOf(id)));
        if (paused.waiting().isEmpty())
        {
            this.paused.remove(item);
            this.walk.watch().itemGoesOn(item.scope().generator());
            this.item = item;
            this.walk.closeItem(this.generatorOf(item), item.scope());
            this.group.closed(item);
        }
    }

    private int generatorOf(RelatedItem item)
    {
        return this.layout.indexOf(item.scope().generator());
    }

    /**
     * The item that a generator yielded is the one that runs.
     */
    void generated(NodeId generator, Optional<Object> lane)
    {
        this.item = this.group.generated(generator, lane);
        this.hadItem = true;
    }

    /**
     * @return whether the item that runs already ran that step, or can't yet
     */
    boolean isSkipped(int step)
    {
        return this.skipped.get(step);
    }

    /**
     * The item that runs is at a step that waits for another stream.
     *
     * @param isBlocked whether it won't run the step: it only waits for its turn
     * @return whether it has to, which holds what comes after the step too
     */
    boolean mustWait(int step, boolean isBlocked)
    {
        if (step == this.resumed || !this.group.mustWait(this.item, this.layout.ids[step], isBlocked))
            return false;
        this.skipped.or(this.layout.after[step]);
        this.waiting.add(step);
        return true;
    }

    /**
     * @return the values that a {@link Step.CombineWithin} reads for the item that runs
     */
    List<Object> read(int step)
    {
        List<Object> values = new ArrayList<>();
        for (Slot read : this.group.readBy(this.item, this.layout.ids[step]))
        {
            this.walk.generators().read(this.item.scope(), (Scope.Item) read.scope());
            values.add(this.walk.heap().held(read));
        }
        return Collections.unmodifiableList(values);
    }

    void timed(Instant time)
    {
        this.group.timed(this.item, Optional.of(time));
    }

    /**
     * The item that runs reaches the windows that a step brings it to: those that keep it hold the value they relate, which
     * is the one a key was told from, or the step's own.
     */
    void arrived(int step, Slot slot, Object value)
    {
        var related = this.layout.steps[step] instanceof Step.ItemKey(_, _, var input) ? new Slot(input, slot.scope()) : slot;
        int windows = this.group.arrived(this.item, slot.step(), value);
        for (int i = 0; i < windows; i++)
        {
            this.walk.heap().hold(related);
            this.walk.generators().keep((Scope.Item) slot.scope());
        }
    }

    /**
     * The item that runs went as far as it goes for now: it's over, unless some of its steps wait.
     */
    void itemRan(int generator) throws StepFailure
    {
        var pending = (BitSet) this.abandoned.clone();
        this.waiting.forEach(waiting -> pending.or(this.layout.after[waiting]));
        this.group.passed(this.item, id -> pending.get(this.layout.indexOf(id)));
        if (this.waiting.isEmpty())
        {
            this.walk.closeItem(generator, this.item.scope());
            this.group.closed(this.item);
        }
        else {
            this.paused.put(this.item, new Paused(new TreeSet<>(this.waiting), (BitSet) this.abandoned.clone(), this.walk.interruptions().take(generator)));
            this.walk.watch().itemWaits(this.item.scope().generator());
        }
        this.skipped.clear();
        this.abandoned.clear();
        this.waiting.clear();
    }
}
