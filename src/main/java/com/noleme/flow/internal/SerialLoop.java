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
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Runs a compiled flow on the calling thread: a walk over its order, where a stream segment loops over its items and
 * runs its units once per item, a nested segment looping over its own items within each of them, so that one item per
 * level is in memory.
 *
 * Related streams take turns: each turn activates one of them, and runs the item it generated to its end. A generator
 * that waits for its next item delays the others.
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
    /* For the first generator of each group of streams that run together, all of them: itself alone, unless related to others */
    private final int[][] groups;
    /* For each generator of a stream that only serves others, those of the streams it serves */
    private final int[][] served;
    /* For each step that ends a stream, that stream's generator, and -1 for the others */
    private final int[] stops;
    /* Which steps are read through Latest */
    private final boolean[] latest;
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
    private final Predicate<NodeId> turns;

    /**
     * @param heaps creates each run's heap
     */
    public SerialLoop(CompiledFlow flow, Supplier<Heap> heaps)
    {
        this(flow, heaps, _ -> true);
    }

    /**
     * @param heaps creates each run's heap
     * @param turns whether a stream, known by its generator, takes the turn it is offered: the streams of a group are
     *              offered one each, in order, again and again
     */
    SerialLoop(CompiledFlow flow, Supplier<Heap> heaps, Predicate<NodeId> turns)
    {
        this.heaps = heaps;
        this.turns = turns;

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
        this.groups = new int[size][];
        this.served = new int[size][];
        this.stops = new int[size];
        this.latest = new boolean[size];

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
            this.stops[i] = Optional.ofNullable(flow.stops().get(id)).map(index::get).orElse(-1);
            this.served[i] = indices(flow.serves().getOrDefault(id, List.of()), index);
            this.groups[i] = new int[] { i };
            if (step instanceof Step.CombineLatest(_, _, _, var read))
                this.latest[index.get(read)] = true;
            if (step instanceof Step.Accumulate(_, _, var stream))
            {
                this.streams[i] = index.get(flow.generatorOf(stream).orElseThrow());
                this.accumulators[index.get(stream)]++;
            }
            deepest = Math.max(deepest, this.levels[i] + (step instanceof Step.Generate ? 1 : 0));
        }
        this.depth = deepest + 1;
        for (Unit unit : flow.order())
        {
            if (unit instanceof Unit.Group(var segments))
            {
                var generators = segments.stream().map(Unit.Segment::generator).toList();
                this.groups[index.get(generators.getFirst())] = indices(generators, index);
            }
        }
    }

    /**
     * @throws StepFailure as soon as an actor fails, or a generator's closing or an item's callback; if closing a
     *                     generator fails then, it is suppressed
     * @throws StorageFailure as soon as the run's store or a codec fails; if a step failed first, and closing the store
     *                        fails then, it is suppressed
     */
    public void run(Input input, WriteableOutput output) throws StepFailure
    {
        try (var heap = this.heaps.get(); var generators = new Generators(heap)) {
            this.runUnits(0, this.steps.length, Scope.ROOT, new Run(input, output, heap, generators, this.steps.length, this.depth));

            if (heap.holdsItemValues())
                throw new IllegalStateException("Internal error: the run ended with values of stream items left");
            generators.runDone();
        }
    }

    /**
     * Runs the steps of one scope, in order: the root scope, or one item. A segment runs its whole stream in place, and
     * a group all of its streams.
     *
     * @param from the first index of the scope's units
     * @param to the index after its last one
     */
    private void runUnits(int from, int to, Scope scope, Run run) throws StepFailure
    {
        for (int i = from; i < to; i++)
        {
            if (this.steps[i] instanceof Step.Generate)
            {
                int[] group = this.groups[i];
                this.runGroup(group, scope, run);
                /* The streams' steps, which ran once per item: the segments of a group follow each other */
                i = group[group.length - 1] + this.segmentSizes[group[group.length - 1]];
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
            if (step instanceof Step.CombineLatest(_, _, _, var read))
                inputs.add(run.heap.latest(read));
        }

        var slot = new Slot(this.ids[index], scope);
        this.apply(index, StepExecution.execute(step, slot, inputs, run.input, Optional.empty()), run, from, to);
    }

    /**
     * Runs a stream to its end, or several related ones in turns until each has ended. A stream whose generator is
     * blocked doesn't start, and its generator isn't created. Its accumulators then receive no items.
     *
     * @param group the streams' generators
     * @param parent the scope the streams run within
     */
    private void runGroup(int[] group, Scope parent, Run run) throws StepFailure
    {
        for (int generator : group)
        {
            run.items[generator] = 0;
            run.ended[generator] = this.isBlocked(generator, run);
        }

        boolean open = true;
        while (open)
        {
            open = false;
            for (int generator : group)
            {
                if (this.isOver(generator, run))
                    this.closeStream(generator, parent, run);
                else {
                    open = true;
                    if (this.turns.test(this.ids[generator]))
                        this.activate(generator, parent, run);
                }
            }
        }
    }

    /**
     * Lets go of the generator of a stream that is over, if it was created and wasn't already.
     */
    private void closeStream(int generator, Scope parent, Run run) throws StepFailure
    {
        if (run.instances[generator] instanceof AutoCloseable)
        {
            run.generators.streamClosed(new Slot(this.ids[generator], parent));
            closeGenerators(run);
        }
        run.instances[generator] = null;
    }

    private static void closeGenerators(Run run) throws StepFailure
    {
        for (var closing = run.generators.nextClosing(); closing.isPresent(); closing = run.generators.nextClosing())
            closing.get().run();
    }

    /**
     * @return whether a stream won't generate again: it ended, or it only serves streams that are over
     */
    private boolean isOver(int generator, Run run)
    {
        if (run.ended[generator])
            return true;
        for (int other : this.served[generator])
        {
            if (!this.isOver(other, run))
                return false;
        }
        return this.served[generator].length > 0;
    }

    /**
     * Calls a stream's generator once, and runs the item it generated, if any.
     */
    private void activate(int index, Scope parent, Run run) throws StepFailure
    {
        NodeId generatorId = this.ids[index];
        Optional<Generator<?>> generator = Optional.ofNullable(run.instances[index]);
        List<Object> inputs = List.of();
        if (generator.isEmpty())
        {
            inputs = new ArrayList<>(this.inputs[index].length);
            for (NodeId required : this.inputs[index])
                inputs.add(run.heap.consume(required, parent));
        }

        var scope = new Scope.Item(parent, generatorId, run.items[index]);
        var slot = new Slot(generatorId, scope);
        switch (StepExecution.execute(this.steps[index], slot, inputs, run.input, generator)) {
            case Outcome.Failed(_, var error) -> throw new StepFailure(slot, error);
            /* The supplier itself interrupted: the stream doesn't start */
            case Outcome.Interrupted _ -> run.ended[index] = true;
            case Outcome.Completed _ -> throw new IllegalStateException("A generator step completed without generating: " + generatorId);
            case Outcome.Generated(_, var created, var next) -> {
                if (generator.isEmpty())
                {
                    run.instances[index] = created;
                    if (created instanceof AutoCloseable)
                        run.generators.created(Generators.streamOf(scope), created);
                }
                switch (next) {
                    case Next.Item<?>(var value, var onDone) -> {
                        run.items[index]++;
                        onDone.ifPresent(callback -> run.generators.generated(scope, callback));
                        this.keep(index, slot, value, run);
                        this.runItem(index, scope, run);
                    }
                    /* The next activation tries the same item again */
                    case Next.Skip<?> _ -> {}
                    case Next.End<?> _ -> run.ended[index] = true;
                }
            }
        }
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
        boolean accumulated = run.heap.retain(new Slot(this.ids[generator], scope), this.accumulators[generator]);
        for (int i = from; i < to; i++)
        {
            accumulated |= run.heap.retain(new Slot(this.ids[i], scope), this.accumulators[i]);
            /* A nested stream's values live in its own items, which retained them as they closed */
            if (this.steps[i] instanceof Step.Generate)
                i += this.segmentSizes[i];
        }

        run.generators.itemClosed(scope, accumulated);
        closeGenerators(run);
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
                this.keep(index, slot, value, run);
                if (this.stops[index] >= 0)
                    run.ended[this.stops[index]] = true;
            }
            case Outcome.Interrupted _ -> this.block(index, run.blocked[this.levels[index]], from, to);
            case Outcome.Failed(var slot, var error) -> throw new StepFailure(slot, error);
            case Outcome.Generated(var slot, _, _) -> throw new IllegalStateException("Only a generator step generates: " + slot.step());
        }
    }

    private void keep(int index, Slot slot, Object value, Run run) throws StepFailure
    {
        if (this.latest[index])
        {
            run.heap.pushLatest(slot, value, this.consumers[index]);
            run.generators.latestReplaced();
            closeGenerators(run);
        }
        else
            run.heap.push(slot, value, this.consumers[index]);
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

    private static int[] indices(List<NodeId> steps, Map<NodeId, Integer> index)
    {
        return steps.stream()
            .mapToInt(index::get)
            .toArray()
        ;
    }

    /**
     * Lays the order's units out as one sequence, each segment's generator right before its items' units.
     */
    private static void flatten(List<? extends Unit> units, int level, List<NodeId> order, Map<NodeId, Integer> levels, Map<NodeId, Integer> sizes)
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
                case Unit.Group(var segments) -> flatten(segments, level, order, levels, sizes);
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
        final Generators generators;
        /* By level, what interruptions blocked: in the root scope, then in the current item of each level, cleared after that item */
        final boolean[][] blocked;
        /*
         * For each generator, how many items its latest stream generated, whether it won't generate more, and its instance:
         * the run's Generators only know those to close, since most have nothing to
         */
        final long[] items;
        final boolean[] ended;
        final Generator<?>[] instances;

        Run(Input input, WriteableOutput output, Heap heap, Generators generators, int steps, int depth)
        {
            this.input = input;
            this.output = output;
            this.heap = heap;
            this.generators = generators;
            this.blocked = new boolean[depth][steps];
            this.items = new long[steps];
            this.ended = new boolean[steps];
            this.instances = new Generator<?>[steps];
        }
    }
}
