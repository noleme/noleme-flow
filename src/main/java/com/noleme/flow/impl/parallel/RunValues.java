package com.noleme.flow.impl.parallel;

import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.impl.parallel.scheduler.Command;
import com.noleme.flow.internal.execution.Generators;
import com.noleme.flow.internal.execution.Outcome;
import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.execution.StepFailure;
import com.noleme.flow.internal.heap.Heap;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.OnError;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.io.output.WriteableOutput;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The values of a run: what its steps read, and what is kept of what they return. Owned by the loop's thread.
 */
final class RunValues
{
    private final ValueUses uses;
    private final Heap heap;
    private final Generators generators;
    private final WriteableOutput output;
    /* What accumulators have added up, for those that wait for more items */
    private final Map<Slot, Outcome.Folded> folded = new HashMap<>();

    RunValues(ValueUses uses, Heap heap, Generators generators, WriteableOutput output)
    {
        this.uses = uses;
        this.heap = heap;
        this.generators = generators;
        this.output = output;
    }

    /**
     * @return what a generator activation takes: only the one that creates the generator reads its input, once, in the scope
     *         its stream runs within
     */
    List<Object> activation(Step step, Scope.Item item, boolean isCreated)
    {
        return isCreated ? List.of() : this.consume(step, item.parent());
    }

    /**
     * @return what the step takes
     */
    List<Object> inputs(Step step, Scope scope, Command.Reads reads)
    {
        return switch (reads) {
            case Command.Reads.Items(var count) -> List.of(this.items(step, scope, 0, count));
            case Command.Reads.Batch(var from, var to, _) -> this.items(step, scope, from, to);
            case Command.Reads.Pair(var left, var right) -> Arrays.asList(this.readOnce(left), this.readOnce(right));
            case Command.Reads.Window(var start, var values) -> List.of(start, values.stream().map(this::readOnce).toList());
            case Command.Reads.Kept(var values, var taken) -> {
                values.forEach(value -> this.generators.read((Scope.Item) scope, (Scope.Item) value.scope()));
                var inputs = this.consume(step, scope);
                inputs.add(taken.of(values.stream().map(this.heap::held).toList()));
                yield inputs;
            }
            case Command.Reads.Nothing _ -> {
                var inputs = this.consume(step, scope);
                if (step instanceof Step.CombineSoFar(_, _, _, var read))
                    inputs.add(this.heap.latest(read));
                yield inputs;
            }
        };
    }

    private List<Object> items(Step step, Scope scope, long from, long to)
    {
        NodeId input = step.inputs().getFirst();
        return this.heap.consumeAll(input, this.uses.flow().generatorOf(input).orElseThrow(), scope, from, to);
    }

    /**
     * Gives an accumulator what it has added up, unless it has yet to start. It's the only one to have it until it's done with a
     * batch.
     */
    Optional<Outcome.Folded> takeFolded(Slot slot)
    {
        return Optional.ofNullable(this.folded.remove(slot));
    }

    /**
     * Reads a value that the reader has held, and lets go of it.
     */
    private Object readOnce(Slot slot)
    {
        Object value = this.heap.held(slot);
        this.heap.letGo(slot);
        return value;
    }

    private List<Object> consume(Step step, Scope scope)
    {
        List<Object> inputs = new ArrayList<>();
        for (NodeId input : step.inputs())
        {
            if (!(step instanceof Step.FirstOf) || this.heap.has(input, scope))
                inputs.add(this.heap.consume(input, scope));
        }
        return inputs;
    }

    /**
     * @return how the failures of the step are handled, along with the values that its conditions need; empty if they all
     *         fail the run
     */
    Optional<OnError> onError(Slot slot)
    {
        return Optional.ofNullable(this.uses.flow().onErrors().get(slot.step()))
            .map(onError -> onError.others().isEmpty() ? onError : onError.given(this.heap.consumePresent(onError.others(), slot.scope())))
        ;
    }

    /**
     * Keeps what a step returned, for those that read it.
     */
    void record(Outcome outcome) throws StepFailure
    {
        switch (outcome) {
            case Outcome.Completed(var slot, var value) -> {
                if (this.uses.flow().steps().get(slot.step()) instanceof Step.Collect(_, var identifier, _))
                    this.output.set(identifier, value);
                this.keep(slot, value);
            }
            case Outcome.Generated(var slot, _, var next, _) -> {
                if (next instanceof Next.Item<?>(var value, var onDone))
                {
                    onDone.ifPresent(callback -> this.generators.generated((Scope.Item) slot.scope(), callback));
                    this.keep(slot, value);
                }
            }
            case Outcome.Folded folded -> this.folded.put(folded.slot(), folded);
            case Outcome.Timed(var slot, var value, _) -> this.keep(slot, value);
            case Outcome.Caught caught -> this.keep(caught.branch(), caught.letter());
            case Outcome.Interrupted _, Outcome.Failed _ -> {}
        }
    }

    private void keep(Slot slot, Object value) throws StepFailure
    {
        int consumers = this.uses.consumersOf(slot.step());
        if (this.uses.isLatestRead(slot.step()))
        {
            this.generators.keep((Scope.Item) slot.scope());
            Optional<Slot> outdated = this.heap.pushLatest(slot, value, consumers);
            if (outdated.isPresent())
                this.generators.letGo((Scope.Item) outdated.get().scope());
        }
        else if (this.uses.isOpened(slot.step()))
            this.heap.pushOpened(slot, value, consumers);
        else
            this.heap.push(slot, value, consumers);
    }

    /**
     * An item is made from the values of others, which it holds until it reads them.
     */
    void derived(Scope.Item item, List<Slot> sources)
    {
        sources.forEach(this.heap::share);
        this.generators.derived(item, sources.stream().map(source -> (Scope.Item) source.scope()).toList());
    }

    void held(Slot value, int windows)
    {
        for (int i = 0; i < windows; i++)
        {
            this.heap.hold(value);
            this.generators.keep((Scope.Item) value.scope());
        }
    }

    /**
     * @param isDone whether the window has no more use for the value. Otherwise, its item is never done
     */
    void released(Slot value, boolean isDone) throws StepFailure
    {
        this.heap.letGo(value);
        if (isDone)
            this.generators.letGo((Scope.Item) value.scope());
    }

    /**
     * An accumulator won't run: lets go of what it would have read, and of what it has added up.
     */
    void accumulatorAbandoned(Slot slot, Command.Reads reads)
    {
        /* shortcut: values in the store are read back only to be dropped, let the heap skip that if a profile shows it */
        this.inputs(this.uses.flow().steps().get(slot.step()), slot.scope(), reads);
        this.folded.remove(slot);
    }

    /**
     * Lets go of everything, as the run failed, what accumulators have added up included. This takes no memory.
     */
    void abandon()
    {
        this.heap.abandon();
        this.folded.clear();
    }

    /**
     * Lets go of what is left in an item: inputs of blocked steps. Only what its accumulators read is kept.
     */
    void itemClosed(Scope.Item item) throws StepFailure
    {
        boolean accumulated = this.retain(new Slot(item.generator(), item));
        for (NodeId step : this.uses.stepsOf(item.generator()))
            accumulated |= this.retain(new Slot(step, item));
        this.generators.itemClosed(item, accumulated);
    }

    private boolean retain(Slot slot)
    {
        return this.heap.retain(slot, this.uses.accumulatorsOf(slot.step()));
    }
}
