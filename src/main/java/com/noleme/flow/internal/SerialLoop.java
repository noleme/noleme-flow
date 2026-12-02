package com.noleme.flow.internal;

import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.WriteableOutput;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;

/**
 * Runs a compiled flow on the calling thread: a walk over its order, where a stream segment loops over its items and
 * runs its steps once per item, so that one item at a time is in memory.
 *
 * An interruption blocks the steps that wait for the interrupted step, directly or not, in the same scope: those that
 * consume its value, and those that wait for it through {@code waitFor(…)}. The rest of the run, and the other items of a
 * stream, go on. An accumulator is never blocked: it receives whatever items completed, possibly none.
 */
public final class SerialLoop
{
    /*
     * Each step is known by its index: its position in the flow's order, where a segment's generator comes right before
     * its steps. A run walks these arrays and never looks a step up by its id.
     */
    private final NodeId[] ids;
    private final Step[] steps;
    /* For each step, the ids of the steps whose values it consumes, in the order of Step.inputs() */
    private final NodeId[][] inputs;
    /* For each step, how many steps consume its value */
    private final int[] consumers;
    /* For each generator, how many steps its segment runs per item: they are the indices right after it */
    private final int[] segmentSizes;
    /* For an accumulator, the index of its stream's generator */
    private final int[] streams;
    /* For each step, the steps that wait for it: those that consume its value, and those that ignore it */
    private final int[][] waiters;
    /* For each step whose items a stream's accumulators read, how many of them do */
    private final int[] accumulators;

    public SerialLoop(CompiledFlow flow)
    {
        List<NodeId> order = new ArrayList<>();
        for (Unit unit : flow.order())
        {
            switch (unit) {
                case Unit.Single(var step) -> order.add(step);
                case Unit.Segment(var generator, var members) -> {
                    order.add(generator);
                    order.addAll(members);
                }
            }
        }

        Map<NodeId, Integer> index = new HashMap<>();
        for (NodeId id : order)
            index.put(id, index.size());

        int size = order.size();
        this.ids = order.toArray(NodeId[]::new);
        this.steps = new Step[size];
        this.inputs = new NodeId[size][];
        this.consumers = new int[size];
        this.segmentSizes = new int[size];
        this.streams = new int[size];
        this.waiters = new int[size][];
        this.accumulators = new int[size];

        Map<NodeId, List<Integer>> waiting = new HashMap<>();
        flow.requirements().forEach((step, requirements) -> {
            for (Requirement requirement : requirements)
                waiting.computeIfAbsent(requirement.step(), _ -> new ArrayList<>()).add(index.get(step));
        });
        for (int i = 0; i < size; i++)
        {
            NodeId id = this.ids[i];
            Step step = flow.steps().get(id);
            this.steps[i] = step;
            this.inputs[i] = step.inputs().toArray(NodeId[]::new);
            this.consumers[i] = flow.consumersOf(id);
            this.waiters[i] = waiting.getOrDefault(id, List.of()).stream()
                .mapToInt(Integer::intValue)
                .toArray()
            ;
            if (step instanceof Step.Accumulate(_, _, var stream))
            {
                this.streams[i] = index.get(flow.generatorOf(stream).orElseThrow());
                this.accumulators[index.get(stream)]++;
            }
        }
        for (Unit unit : flow.order())
        {
            if (unit instanceof Unit.Segment(var generator, var members))
                this.segmentSizes[index.get(generator)] = members.size();
        }
    }

    /**
     * @throws StepFailure as soon as an actor fails
     */
    public void run(Input input, WriteableOutput output) throws StepFailure
    {
        var run = new Run(input, output, this.steps.length);
        for (int i = 0; i < this.steps.length; i++)
        {
            if (this.steps[i] instanceof Step.Generate generate)
            {
                this.runSegment(i, generate, run);
                /* The segment's steps, which ran once per item */
                i += this.segmentSizes[i];
            }
            else
                this.runSingle(i, run);
        }

        if (!run.heap.holdsRootValuesOnly())
            throw new IllegalStateException("Internal error: the run ended with values of stream items left");
    }

    private void runSingle(int index, Run run) throws StepFailure
    {
        if (run.blocked[index])
            return;

        Step step = this.steps[index];
        List<Object> inputs = new ArrayList<>(this.inputs[index].length);
        if (step instanceof Step.Accumulate)
        {
            int generator = this.streams[index];
            inputs.add(run.heap.consumeAll(this.inputs[index][0], this.ids[generator], Scope.ROOT, run.items[generator]));
        }
        else {
            for (NodeId required : this.inputs[index])
                inputs.add(run.heap.consume(required, Scope.ROOT));
        }

        var slot = new Slot(this.ids[index], Scope.ROOT);
        this.apply(index, StepExecution.execute(step, slot, inputs, run.input, Optional.empty()), run, run.blocked, 0, this.steps.length);
    }

    /**
     * A segment whose generator is blocked doesn't start, and its generator isn't created. Its accumulators then receive
     * no items.
     */
    private void runSegment(int index, Step.Generate step, Run run) throws StepFailure
    {
        if (run.blocked[index])
            return;

        NodeId generatorId = this.ids[index];
        List<Object> generatorInputs = new ArrayList<>(this.inputs[index].length);
        for (NodeId required : this.inputs[index])
            generatorInputs.add(run.heap.consume(required, Scope.ROOT));

        Optional<Generator<?>> generator = Optional.empty();
        long items = 0;
        boolean hasNext = true;
        while (hasNext)
        {
            var scope = new Scope.Item(Scope.ROOT, generatorId, items);
            var slot = new Slot(generatorId, scope);
            var outcome = StepExecution.execute(step, slot, generator.isEmpty() ? generatorInputs : List.of(), run.input, generator);

            switch (outcome) {
                case Outcome.Failed(_, var error) -> throw new StepFailure(slot, error);
                /* The supplier itself interrupted: the stream doesn't start */
                case Outcome.Interrupted _ -> hasNext = false;
                case Outcome.Completed _ -> throw new IllegalStateException("A generator step completed without generating: " + generatorId);
                case Outcome.Generated(_, var created, var item, var more) -> {
                    generator = Optional.of(created);
                    hasNext = more;
                    if (item.isPresent())
                    {
                        if (item.get() instanceof Outcome.Completed(_, var value))
                        {
                            run.heap.push(slot, value, this.consumers[index]);
                            this.runItem(index, scope, run);
                        }
                        items++;
                    }
                }
            }
        }
        run.items[index] = items;
    }

    /**
     * @param generator the index of the segment's generator, whose steps are the indices right after it
     */
    private void runItem(int generator, Scope.Item scope, Run run) throws StepFailure
    {
        int from = generator + 1;
        int to = from + this.segmentSizes[generator];
        for (int i = from; i < to; i++)
        {
            if (run.blocked[i] || run.itemBlocked[i])
                continue;

            List<Object> inputs = new ArrayList<>(this.inputs[i].length);
            for (NodeId required : this.inputs[i])
                inputs.add(run.heap.consume(required, scope));

            var slot = new Slot(this.ids[i], scope);
            this.apply(i, StepExecution.execute(this.steps[i], slot, inputs, run.input, Optional.empty()), run, run.itemBlocked, from, to);
        }
        Arrays.fill(run.itemBlocked, from, to, false);

        /* Values left in the item are inputs of blocked steps: only those its accumulators read are kept */
        for (int i = generator; i < to; i++)
            run.heap.retain(new Slot(this.ids[i], scope), this.accumulators[i]);
    }

    /**
     * @param blocked where to record the steps an interruption blocks
     * @param from the first index an interruption may block, the rest of the run being out of its scope
     * @param to the index after the last one an interruption may block
     */
    private void apply(int index, Outcome outcome, Run run, boolean[] blocked, int from, int to) throws StepFailure
    {
        switch (outcome) {
            case Outcome.Completed(var slot, var value) -> {
                if (this.steps[index] instanceof Step.Collect(_, var identifier, _))
                    run.output.set(identifier, value);
                run.heap.push(slot, value, this.consumers[index]);
            }
            case Outcome.Interrupted _ -> this.block(index, blocked, from, to);
            case Outcome.Failed(var slot, var error) -> throw new StepFailure(slot, error);
            case Outcome.Generated(var slot, _, _, _) -> throw new IllegalStateException("Only a generator step generates: " + slot.step());
        }
    }

    private void block(int interrupted, boolean[] blocked, int from, int to)
    {
        Queue<Integer> queue = new ArrayDeque<>();
        for (int waiting : this.waiters[interrupted])
            queue.add(waiting);
        while (!queue.isEmpty())
        {
            int index = queue.poll();
            if (this.steps[index] instanceof Step.Accumulate || index < from || index >= to || blocked[index])
                continue;
            blocked[index] = true;
            for (int waiting : this.waiters[index])
                queue.add(waiting);
        }
    }

    /**
     * The state of one run, owned by the calling thread. Its arrays are indexed like the loop's.
     */
    private static final class Run
    {
        final Input input;
        final WriteableOutput output;
        final Heap heap = new Heap();
        final boolean[] blocked;
        /* What interruptions blocked in the current item, cleared after each item */
        final boolean[] itemBlocked;
        /* For each generator, how many items its stream generated */
        final long[] items;

        Run(Input input, WriteableOutput output, int steps)
        {
            this.input = input;
            this.output = output;
            this.blocked = new boolean[steps];
            this.itemBlocked = new boolean[steps];
            this.items = new long[steps];
        }
    }
}
