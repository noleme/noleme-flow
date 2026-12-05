package com.noleme.flow.internal;

import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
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
import java.util.function.Supplier;

/**
 * Runs a compiled flow on the calling thread: a walk over its order, where a stream segment loops over its items and
 * runs its units once per item, a nested segment looping over its own items within each of them, so that one item per
 * level is in memory.
 *
 * An interruption blocks the steps that wait for the interrupted step, directly or not, in the same scope: those that
 * consume its value, and those that wait for it through {@code waitFor(…)}. The rest of the run, and the other items of a
 * stream, go on. An accumulator is never blocked: it receives whatever items completed, possibly none.
 */
public final class SerialLoop
{
    /*
     * Each step is known by its index: its position in the flow's order, where a segment's generator comes right before
     * the units of its items, nested segments included. A run walks these arrays and never looks a step up by its id.
     */
    private final NodeId[] ids;
    private final Step[] steps;
    /* For each step, the ids of the steps whose values it consumes, in the order of Step.inputs() */
    private final NodeId[][] inputs;
    /* For each step, how many steps consume its value */
    private final int[] consumers;
    /* For each generator, how many steps run per item of its stream, nested ones included: they are the indices right after it */
    private final int[] segmentSizes;
    /* For each step, how many streams enclose the scope it runs in; for a generator, the scope its stream runs within */
    private final int[] levels;
    /* For an accumulator, the index of its stream's generator */
    private final int[] streams;
    /* For each step, the steps that wait for it: those that consume its value, and those that ignore it */
    private final int[][] waiters;
    /* For each step whose items a stream's accumulators read, how many of them do */
    private final int[] accumulators;
    /* How many levels the flow's scopes have, the root one included */
    private final int depth;
    private final Supplier<Heap> heaps;

    /**
     * @param heaps creates each run's heap
     */
    public SerialLoop(CompiledFlow flow, Supplier<Heap> heaps)
    {
        this.heaps = heaps;

        List<NodeId> order = new ArrayList<>();
        Map<NodeId, Integer> levels = new HashMap<>();
        Map<NodeId, Integer> sizes = new HashMap<>();
        flatten(flow.order(), 0, order, levels, sizes);

        Map<NodeId, Integer> index = new HashMap<>();
        for (NodeId id : order)
            index.put(id, index.size());

        int size = order.size();
        this.ids = order.toArray(NodeId[]::new);
        this.steps = new Step[size];
        this.inputs = new NodeId[size][];
        this.consumers = new int[size];
        this.segmentSizes = new int[size];
        this.levels = new int[size];
        this.streams = new int[size];
        this.waiters = new int[size][];
        this.accumulators = new int[size];

        Map<NodeId, List<Integer>> waiting = new HashMap<>();
        flow.requirements().forEach((step, requirements) -> {
            for (Requirement requirement : requirements)
                waiting.computeIfAbsent(requirement.step(), _ -> new ArrayList<>()).add(index.get(step));
        });
        int deepest = 0;
        for (int i = 0; i < size; i++)
        {
            NodeId id = this.ids[i];
            Step step = flow.steps().get(id);
            this.steps[i] = step;
            this.inputs[i] = step.inputs().toArray(NodeId[]::new);
            this.consumers[i] = flow.consumersOf(id);
            this.segmentSizes[i] = sizes.getOrDefault(id, 0);
            this.levels[i] = levels.get(id);
            this.waiters[i] = waiting.getOrDefault(id, List.of()).stream()
                .mapToInt(Integer::intValue)
                .toArray()
            ;
            if (step instanceof Step.Accumulate(_, _, var stream))
            {
                this.streams[i] = index.get(flow.generatorOf(stream).orElseThrow());
                this.accumulators[index.get(stream)]++;
            }
            deepest = Math.max(deepest, this.levels[i] + (step instanceof Step.Generate ? 1 : 0));
        }
        this.depth = deepest + 1;
    }

    /**
     * @throws StepFailure as soon as an actor fails
     * @throws StorageFailure as soon as the run's store or a codec fails; if a step failed first, and closing the store
     *                        fails then, it is suppressed
     */
    public void run(Input input, WriteableOutput output) throws StepFailure
    {
        try (var heap = this.heaps.get()) {
            this.runUnits(0, this.steps.length, Scope.ROOT, new Run(input, output, heap, this.steps.length, this.depth));

            if (!heap.holdsRootValuesOnly())
                throw new IllegalStateException("Internal error: the run ended with values of stream items left");
        }
    }

    /**
     * Runs the steps of one scope, in order: the root scope, or one item. A segment runs its whole stream in place.
     *
     * @param from the first index of the scope's units
     * @param to the index after its last one
     */
    private void runUnits(int from, int to, Scope scope, Run run) throws StepFailure
    {
        for (int i = from; i < to; i++)
        {
            if (this.steps[i] instanceof Step.Generate generate)
            {
                this.runSegment(i, generate, scope, run);
                /* The segment's steps, which ran once per item */
                i += this.segmentSizes[i];
            }
            else
                this.runStep(i, scope, from, to, run);
        }
    }

    private void runStep(int index, Scope scope, int from, int to, Run run) throws StepFailure
    {
        if (this.isBlocked(index, run))
            return;

        Step step = this.steps[index];
        List<Object> inputs = new ArrayList<>(this.inputs[index].length);
        if (step instanceof Step.Accumulate)
        {
            int generator = this.streams[index];
            inputs.add(run.heap.consumeAll(this.inputs[index][0], this.ids[generator], scope, run.items[generator]));
        }
        else {
            for (NodeId required : this.inputs[index])
                inputs.add(run.heap.consume(required, scope));
        }

        var slot = new Slot(this.ids[index], scope);
        this.apply(index, StepExecution.execute(step, slot, inputs, run.input, Optional.empty()), run, from, to);
    }

    /**
     * A segment whose generator is blocked doesn't start, and its generator isn't created. Its accumulators then receive
     * no items.
     *
     * @param parent the scope the stream runs within
     */
    private void runSegment(int index, Step.Generate step, Scope parent, Run run) throws StepFailure
    {
        if (this.isBlocked(index, run))
        {
            run.items[index] = 0;
            return;
        }

        NodeId generatorId = this.ids[index];
        List<Object> generatorInputs = new ArrayList<>(this.inputs[index].length);
        for (NodeId required : this.inputs[index])
            generatorInputs.add(run.heap.consume(required, parent));

        Optional<Generator<?>> generator = Optional.empty();
        long items = 0;
        boolean hasNext = true;
        while (hasNext)
        {
            var scope = new Scope.Item(parent, generatorId, items);
            var slot = new Slot(generatorId, scope);
            var outcome = StepExecution.execute(step, slot, generator.isEmpty() ? generatorInputs : List.of(), run.input, generator);

            switch (outcome) {
                case Outcome.Failed(_, var error) -> throw new StepFailure(slot, error);
                /* The supplier itself interrupted: the stream doesn't start */
                case Outcome.Interrupted _ -> hasNext = false;
                case Outcome.Completed _ -> throw new IllegalStateException("A generator step completed without generating: " + generatorId);
                case Outcome.Generated(_, var created, var next) -> {
                    generator = Optional.of(created);
                    switch (next) {
                        case Next.Item<?>(var value) -> {
                            run.heap.push(slot, value, this.consumers[index]);
                            this.runItem(index, scope, run);
                            items++;
                        }
                        /* The next activation tries the same item again */
                        case Next.Skip<?> _ -> {}
                        case Next.End<?> _ -> hasNext = false;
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
        this.runUnits(from, to, scope, run);
        Arrays.fill(run.blocked[this.levels[generator] + 1], from, to, false);

        /* Values left in the item are inputs of blocked steps: only those its accumulators read are kept */
        run.heap.retain(new Slot(this.ids[generator], scope), this.accumulators[generator]);
        for (int i = from; i < to; i++)
        {
            run.heap.retain(new Slot(this.ids[i], scope), this.accumulators[i]);
            /* A nested stream's values live in its own items, which retained them as they closed */
            if (this.steps[i] instanceof Step.Generate)
                i += this.segmentSizes[i];
        }
    }

    /**
     * @param from the first index an interruption may block, the rest of the run being out of its scope
     * @param to the index after the last one an interruption may block
     */
    private void apply(int index, Outcome outcome, Run run, int from, int to) throws StepFailure
    {
        switch (outcome) {
            case Outcome.Completed(var slot, var value) -> {
                if (this.steps[index] instanceof Step.Collect(_, var identifier, _))
                    run.output.set(identifier, value);
                run.heap.push(slot, value, this.consumers[index]);
            }
            case Outcome.Interrupted _ -> this.block(index, run.blocked[this.levels[index]], from, to);
            case Outcome.Failed(var slot, var error) -> throw new StepFailure(slot, error);
            case Outcome.Generated(var slot, _, _) -> throw new IllegalStateException("Only a generator step generates: " + slot.step());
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
     * A step is blocked by an interruption in its own scope, or in any scope enclosing it.
     */
    private boolean isBlocked(int index, Run run)
    {
        for (int level = 0; level <= this.levels[index]; level++)
        {
            if (run.blocked[level][index])
                return true;
        }
        return false;
    }

    /**
     * Lays the order's units out as one sequence, each segment's generator right before its items' units.
     */
    private static void flatten(List<Unit> units, int level, List<NodeId> order, Map<NodeId, Integer> levels, Map<NodeId, Integer> sizes)
    {
        for (Unit unit : units)
        {
            switch (unit) {
                case Unit.Single(var step) -> {
                    order.add(step);
                    levels.put(step, level);
                }
                case Unit.Segment(var generator, var inner) -> {
                    order.add(generator);
                    levels.put(generator, level);
                    int start = order.size();
                    flatten(inner, level + 1, order, levels, sizes);
                    sizes.put(generator, order.size() - start);
                }
            }
        }
    }

    /**
     * The state of one run, owned by the calling thread. Its arrays are indexed like the loop's.
     */
    private static final class Run
    {
        final Input input;
        final WriteableOutput output;
        final Heap heap;
        /* By level, what interruptions blocked: in the root scope, then in the current item of each level, cleared after that item */
        final boolean[][] blocked;
        /* For each generator, how many items its latest stream generated */
        final long[] items;

        Run(Input input, WriteableOutput output, Heap heap, int steps, int depth)
        {
            this.input = input;
            this.output = output;
            this.heap = heap;
            this.blocked = new boolean[depth][steps];
            this.items = new long[steps];
        }
    }
}
