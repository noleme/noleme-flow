package com.noleme.flow.impl.pipeline;

import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.internal.definition.Folding;
import com.noleme.flow.internal.execution.Closing;
import com.noleme.flow.internal.execution.Generators;
import com.noleme.flow.internal.execution.Outcome;
import com.noleme.flow.internal.execution.Resources;
import com.noleme.flow.internal.execution.RunSignal;
import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.execution.StepFailure;
import com.noleme.flow.internal.heap.Heap;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.OnError;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.model.Unit;
import com.noleme.flow.internal.stream.StreamGroup;
import com.noleme.flow.internal.stream.progress.Prefix;
import com.noleme.flow.internal.watch.Watch;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.WriteableOutput;

import java.time.InstantSource;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;

/**
 * One run of a flow: a walk over its {@link Layout}, which holds the state of the run. Its arrays are indexed like the
 * layout's.
 */
final class Walk
{
    private final Layout layout;
    private final Input input;
    private final WriteableOutput output;
    private final Heap heap;
    private final Resources resources;
    private final Generators generators;
    private final Optional<Predicate<NodeId>> chosenTurns;
    private final InstantSource clock;
    private final Interruptions interruptions;
    private final Watch watch;
    private final RunSignal signal;
    private final BooleanSupplier isStopped;
    /* The parts of the flow that have started */
    private final BitSet started = new BitSet();
    /*
     * For each generator, how many items its latest stream generated, whether it won't generate more, and its instance: the
     * run's Generators only know those to close, since most have nothing to
     */
    private final long[] items;
    private final boolean[] ended;
    private final Generator<?>[] instances;
    /* For each generator whose items are added up one by one, which are over; for each accumulator that does, what it has so far */
    private final Prefix[] over;
    private final Outcome.Folded[] folded;
    /* The related streams that run, null outside of a group */
    private Turns turns;

    Walk(Layout layout, Input input, WriteableOutput output, Heap heap, Resources resources, Generators generators, Optional<Predicate<NodeId>> chosenTurns, InstantSource clock, Watch watch, RunSignal signal)
    {
        this.watch = watch;
        this.signal = signal;
        this.isStopped = signal::isInterrupted;
        this.layout = layout;
        this.input = input;
        this.output = output;
        this.heap = heap;
        this.resources = resources;
        this.generators = generators;
        this.chosenTurns = chosenTurns;
        this.clock = clock;
        this.interruptions = new Interruptions(layout);
        this.items = new long[layout.steps.length];
        this.ended = new boolean[layout.steps.length];
        this.instances = new Generator<?>[layout.steps.length];
        this.over = new Prefix[layout.steps.length];
        this.folded = new Outcome.Folded[layout.steps.length];
    }

    void run() throws StepFailure
    {
        this.runUnits(0, this.layout.steps.length, Scope.ROOT);
    }

    /**
     * Runs the steps of one scope, in order: the root scope, or one item. A segment runs its whole stream in place, and
     * a group all of its streams.
     *
     * @param from the first index of the scope's units
     * @param to the index after its last one
     */
    private void runUnits(int from, int to, Scope scope) throws StepFailure
    {
        for (int i = from; i < to; i++)
        {
            /* Skips the steps that the item can't run yet or has already run, and, when the run has to end, the parts of the flow
               that haven't started */
            if (this.turns != null && this.turns.isSkipped(i) || scope instanceof Scope.Root && this.isLeftOut(i))
                i += this.layout.segmentSizes[i];
            else if (this.layout.groups[i] != null)
            {
                int[] generators = this.layout.generators[i];
                this.runGroup(this.layout.groups[i], generators);
                /* The streams' steps, which ran once per item: the segments of a group follow each other */
                i = this.layout.endOf(generators[generators.length - 1]) - 1;
            }
            else if (this.layout.steps[i] instanceof Step.Generate)
            {
                this.runStream(i, scope);
                i += this.layout.segmentSizes[i];
            }
            else
                this.runStep(i, scope, from, to);
        }
    }

    /**
     * @return whether the step has to be skipped, because the run has to end and its part of the flow hasn't started. Otherwise,
     *         this part counts as started from then on
     */
    private boolean isLeftOut(int index)
    {
        int part = this.layout.parts[index];
        if (this.signal.isEnding() && !this.started.get(part))
            return true;
        this.started.set(part);
        return false;
    }

    private void runStep(int index, Scope scope, int from, int to) throws StepFailure
    {
        boolean isBlocked = this.interruptions.isBlocked(index);
        if (this.layout.after[index] != null && this.turns.mustWait(index, isBlocked) || isBlocked)
            return;
        if (this.layout.starts[index] != null)
        {
            /* The first step of an error branch is never executed */
            if (this.layout.steps[index] instanceof Step.Caught)
                return;
            if (this.interruptions.isOutOfBranch(index))
            {
                this.interruptions.leaveOut(index, from, to);
                return;
            }
        }

        var slot = new Slot(this.layout.ids[index], scope);
        var outcome = this.layout.steps[index] instanceof Step.Accumulate(_, Folding<?, ?> _, _) ? this.takeFolded(index, slot) : this.execute(index, slot, this.inputs(index, scope));
        this.apply(index, outcome, from, to);
    }

    /**
     * Actors that only compute never check the interrupt flag of their thread: without this, the run would continue until its end.
     */
    private void checkInterrupted(Slot slot) throws StepFailure
    {
        if (Thread.currentThread().isInterrupted() || this.signal.isInterrupted())
            throw StepFailure.interrupted(slot);
    }

    private Outcome execute(int index, Slot slot, List<Object> inputs) throws StepFailure
    {
        this.checkInterrupted(slot);
        var step = this.layout.steps[index];
        return this.watch.execute(step, slot, inputs, this.input, Optional.empty(), this.signal, this.onError(index, slot.scope()), OptionalLong.empty(), this.isStopped);
    }

    /**
     * @return how the failures of the step are handled, along with the values that its conditions need; empty if they all
     *         fail the run
     */
    private Optional<OnError> onError(int index, Scope scope)
    {
        var onError = this.layout.onErrors[index];
        if (onError == null || onError.others().isEmpty())
            return Optional.ofNullable(onError);
        return Optional.of(onError.given(this.heap.consumePresent(onError.others(), scope)));
    }

    private List<Object> inputs(int index, Scope scope)
    {
        var step = this.layout.steps[index];
        var required = this.layout.inputs[index];
        List<Object> inputs = new ArrayList<>(required.length);
        if (step instanceof Step.Accumulate)
        {
            int generator = this.layout.streams[index];
            inputs.add(this.heap.consumeAll(required[0], this.layout.ids[generator], scope, 0, this.items[generator]));
            return inputs;
        }

        for (NodeId input : required)
        {
            if (!(step instanceof Step.FirstOf) || this.heap.has(input, scope))
                inputs.add(this.heap.consume(input, scope));
        }
        if (step instanceof Step.CombineSoFar(_, _, _, var read))
            inputs.add(this.heap.latest(read));
        else if (step instanceof Step.CombineWithin(_, _, _, _, _, var taken))
            inputs.add(taken.of(this.turns.read(index)));
        return inputs;
    }

    /**
     * Runs a stream to its end. One whose generator is blocked doesn't start, and its generator isn't created. Its
     * accumulators then receive no items.
     *
     * @param parent the scope the stream runs within
     */
    private void runStream(int generator, Scope parent) throws StepFailure
    {
        this.items[generator] = 0;
        this.over[generator] = new Prefix();
        this.ended[generator] = this.interruptions.isBlocked(generator);
        while (!this.ended[generator])
        {
            if (this.chosenTurns.isEmpty() || this.chosenTurns.get().test(this.layout.ids[generator]))
                this.activate(generator, parent);
        }
        this.closeStream(generator, parent);
    }

    private void runGroup(Unit.Group group, int[] generators) throws StepFailure
    {
        for (int generator : generators)
            this.over[generator] = new Prefix();
        this.turns = new Turns(this.layout, this, new StreamGroup(this.layout.flow, group, this.clock, this.watch), generators, this.chosenTurns);
        this.turns.run();
        this.turns = null;
    }

    /**
     * Calls a stream's generator once, and runs the item it generated, if any.
     */
    void activate(int index, Scope parent) throws StepFailure
    {
        var id = this.layout.ids[index];
        Optional<Generator<?>> generator = Optional.ofNullable(this.instances[index]);
        List<Object> inputs = generator.isEmpty() ? this.inputs(index, parent) : List.of();

        var scope = new Scope.Item(parent, id, this.items[index]);
        var slot = new Slot(id, scope);
        this.checkInterrupted(slot);
        switch (this.watch.execute(this.layout.steps[index], slot, inputs, this.input, generator, this.signal, Optional.empty(), OptionalLong.empty(), this.isStopped)) {
            case Outcome.Failed(_, var error) -> throw new StepFailure(slot, error);
            /* The supplier itself interrupted: the stream doesn't start */
            case Outcome.Interrupted _ -> this.stopped(index);
            case Outcome.Completed _, Outcome.Folded _, Outcome.Timed _, Outcome.Caught _ -> throw new IllegalStateException("A generator step completed without generating: " + id);
            case Outcome.Generated(_, var created, var next, var lane) -> {
                if (generator.isEmpty())
                    this.created(index, scope, created);
                switch (next) {
                    case Next.Item<?>(var value, var onDone) -> {
                        this.items[index]++;
                        this.watch.itemOpened(id);
                        onDone.ifPresent(callback -> this.generators.generated(scope, callback));
                        if (this.isRelated(index))
                            this.turns.generated(id, lane);
                        this.keep(index, slot, value);
                        this.runItem(index, scope);
                    }
                    /* The next activation tries the same item again */
                    case Next.Skip<?> _ -> {
                        if (this.isRelated(index))
                            this.turns.group().skipped(id);
                    }
                    case Next.Stop<?> _ -> this.stopped(index);
                    case Next.Restart<?> _ -> {
                        if (this.isRelated(index))
                            this.turns.group().restart(id);
                        /* Nothing of a stream on its own is in progress here */
                        else
                            this.generators.restarted(Set.of(Generators.streamOf(scope)), Set.of());
                    }
                    case Next.End<?> _ -> {
                        this.ended[index] = true;
                        if (this.isRelated(index))
                            this.turns.group().ended(id);
                    }
                }
            }
        }
    }

    /**
     * @return whether the generator's stream is one of those that take turns, and not one that their items start
     */
    private boolean isRelated(int generator)
    {
        return this.turns != null && this.layout.levels[generator] == 0;
    }

    private void created(int index, Scope.Item scope, Generator<?> generator) throws StepFailure
    {
        this.instances[index] = generator;
        if (!this.generators.mustKnow(scope.generator(), generator))
            return;
        this.generators.created(Generators.streamOf(scope), generator);
        this.generators.check();
    }

    /**
     * A generator stopped, or its supplier interrupted: its stream won't generate again, although it may have more items.
     */
    private void stopped(int generator)
    {
        this.ended[generator] = true;
        if (this.isRelated(generator))
            this.turns.group().stopped(this.layout.ids[generator]);
    }

    /**
     * Ends a stream of the root scope where it is, because an item says so.
     */
    private void stop(int generator)
    {
        this.ended[generator] = true;
        if (this.turns != null)
            this.turns.group().stop(this.layout.ids[generator]);
    }

    /**
     * Runs an item made from those of other streams.
     *
     * @param inputs what the actor that makes it takes
     */
    void derive(int index, Scope.Item scope, List<Object> inputs) throws StepFailure
    {
        this.items[index] = scope.index() + 1;
        this.watch.itemOpened(scope.generator());
        this.apply(index, this.execute(index, new Slot(scope.generator(), scope), inputs), index + 1, this.layout.endOf(index));
        this.runItem(index, scope);
    }

    /**
     * Runs an item as far as it goes: to its end, unless some of its steps wait for another stream.
     *
     * @param generator the index of the segment's generator, whose steps are the indices right after it
     */
    void runItem(int generator, Scope.Item scope) throws StepFailure
    {
        this.runUnits(generator + 1, this.layout.endOf(generator), scope);
        if (this.isRelated(generator))
            this.turns.itemRan(generator);
        else
            this.closeItem(generator, scope);
    }

    /**
     * Lets go of an item whose steps all ran, or won't.
     */
    void closeItem(int generator, Scope.Item scope) throws StepFailure
    {
        this.interruptions.clear(generator);
        this.watch.itemClosed(scope.generator());

        /* Values left in the item are inputs of blocked steps: only those its accumulators read are kept */
        boolean accumulated = this.heap.retain(new Slot(this.layout.ids[generator], scope), this.layout.accumulators[generator]);
        /* A nested stream's values live in its own items, which retained them as they closed */
        for (int i = generator + 1; i < this.layout.endOf(generator); i = this.layout.endOf(i))
            accumulated |= this.heap.retain(new Slot(this.layout.ids[i], scope), this.layout.accumulators[i]);
        if (this.layout.folds[generator].length > 0)
            this.addUp(generator, scope);

        Closing.runAll(this.resources.closedWith(scope));
        this.generators.itemClosed(scope, accumulated);
        this.closeGenerators();
    }

    /**
     * An item is over: the accumulators that take the items of its stream one by one get it, once those before it are over too.
     */
    private void addUp(int generator, Scope.Item scope) throws StepFailure
    {
        var over = this.over[generator];
        long from = over.length();
        over.add(scope.index());
        for (int accumulator : this.layout.folds[generator])
        {
            var items = this.heap.consumeAll(this.layout.inputs[accumulator][0], scope.generator(), scope.parent(), from, over.length());
            this.fold(accumulator, new Slot(this.layout.ids[accumulator], scope.parent()), items);
        }
    }

    private Outcome.Folded fold(int accumulator, Slot slot, List<Object> items) throws StepFailure
    {
        return switch (this.watch.fold(this.layout.steps[accumulator], slot, Optional.ofNullable(this.folded[accumulator]), items, OptionalLong.empty(), () -> false)) {
            case Outcome.Folded folded -> this.folded[accumulator] = folded;
            case Outcome.Failed(var failed, var error) -> throw new StepFailure(failed, error);
            case Outcome.Completed _, Outcome.Interrupted _, Outcome.Timed _, Outcome.Generated _, Outcome.Caught _ -> throw new IllegalStateException("An accumulation neither added its items nor failed: " + slot);
        };
    }

    /**
     * @return what an accumulator added up, once its stream is over: what it starts with, if there was no item
     */
    private Outcome takeFolded(int accumulator, Slot slot) throws StepFailure
    {
        var folded = this.fold(accumulator, slot, List.of());
        this.folded[accumulator] = null;
        return new Outcome.Completed(slot, folded.state());
    }

    /**
     * Lets go of the generator of a stream that is over, if it was created and wasn't already.
     */
    void closeStream(int generator, Scope parent) throws StepFailure
    {
        if (this.generators.mustKnow(this.layout.ids[generator], this.instances[generator]))
        {
            this.generators.streamClosed(new Slot(this.layout.ids[generator], parent));
            this.closeGenerators();
        }
        this.instances[generator] = null;
    }

    void closeGenerators() throws StepFailure
    {
        for (var closing = this.generators.nextClosing(); closing.isPresent(); closing = this.generators.nextClosing())
            closing.get().run();
    }

    /**
     * @param from the first index an interruption may block, the rest of the run being out of its scope
     * @param to the index after the last one an interruption may block
     */
    private void apply(int index, Outcome outcome, int from, int to) throws StepFailure
    {
        switch (outcome) {
            case Outcome.Completed(var slot, var value) -> {
                this.interruptions.blockBranches(index, from, to);
                if (this.layout.steps[index] instanceof Step.Collect(_, var identifier, _))
                    this.output.set(identifier, value);
                if (this.layout.opens[index])
                    this.resources.opened(slot, value);
                this.keep(index, slot, value);
                if (this.layout.stops[index] >= 0)
                    this.stop(this.layout.stops[index]);
            }
            case Outcome.Timed(var slot, var value, var time) -> {
                this.interruptions.blockBranches(index, from, to);
                /* Only related streams have a use for it */
                if (this.turns != null)
                    this.turns.timed(time);
                this.keep(index, slot, value);
            }
            case Outcome.Interrupted _ -> this.interruptions.block(index, from, to);
            case Outcome.Caught caught -> {
                int start = this.layout.indexOf(caught.start());
                this.interruptions.blockAllBut(start, index, from, to);
                this.keep(start, caught.branch(), caught.letter());
            }
            case Outcome.Failed(var slot, var error) -> throw new StepFailure(slot, error);
            case Outcome.Folded(var slot, _) -> throw new IllegalStateException("An accumulation that has more to come can't run as a step: " + slot);
            case Outcome.Generated(var slot, _, _, _) -> throw new IllegalStateException("Only a generator step generates: " + slot.step());
        }
    }

    private void keep(int index, Slot slot, Object value) throws StepFailure
    {
        int consumers = this.layout.consumers[index] + this.layout.windows[index];
        if (this.layout.latest[index])
        {
            this.generators.keep((Scope.Item) slot.scope());
            var outdated = this.heap.pushLatest(slot, value, consumers);
            if (outdated.isPresent())
                this.generators.letGo((Scope.Item) outdated.get().scope());
            this.closeGenerators();
        }
        else if (this.layout.opens[index])
            this.heap.pushOpened(slot, value, consumers);
        else
            this.heap.push(slot, value, consumers);
        if (this.layout.arrives[index])
            this.turns.arrived(index, slot, value);
    }

    Heap heap()
    {
        return this.heap;
    }

    Generators generators()
    {
        return this.generators;
    }

    Watch watch()
    {
        return this.watch;
    }

    Interruptions interruptions()
    {
        return this.interruptions;
    }
}
