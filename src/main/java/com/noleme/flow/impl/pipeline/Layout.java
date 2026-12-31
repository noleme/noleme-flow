package com.noleme.flow.impl.pipeline;

import com.noleme.flow.internal.definition.Folding;
import com.noleme.flow.internal.definition.Opening;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.OnError;
import com.noleme.flow.internal.model.Requirement;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.model.Unit;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.function.BiPredicate;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * A compiled flow laid out in arrays, so that a run never looks a step up by its id.
 * <p>
 * Each step is known by its index: its position in the flow's order, where a segment's generator comes right before the units
 * of its items, nested segments included. Nothing here changes once it's built.
 */
final class Layout
{
    final CompiledFlow flow;
    final NodeId[] ids;
    final Step[] steps;
    /* For each step, the ids of the steps whose values it consumes, in the order of Step.inputs() */
    final NodeId[][] inputs;
    /* For each step, how many steps consume its value */
    final int[] consumers;
    /* For each step, the steps that wait for it: those that consume its value, and those that ignore it */
    final int[][] waiters;
    /* For each step, how many streams enclose the scope it runs in; for a generator, the scope its stream runs within */
    final int[] levels;
    /* For each generator, how many steps run per item of its stream, nested ones included: they are the indices right after it */
    final int[] segmentSizes;
    /* For each step, those of them that don't run once it is interrupted */
    final int[][] blocks;
    /* For each step, how its failures are handled, or null if they all fail the run */
    final OnError[] onErrors;
    /* For each step, the first steps of its error branches, or null if it has none */
    final int[][] branches;
    /* For each step that can run after an interruption and belongs to error branches, one or several sets of branches, identified by
       their first steps: the step only runs if all the branches of at least one set are used. Empty for the first steps themselves,
       and null for any other step */
    final int[][][] starts;
    /* For an accumulator, the index of its stream's generator */
    final int[] streams;
    /* For each generator, the accumulators that take the items of its stream one by one */
    final int[][] folds;
    /* For each step whose items a stream's accumulators read, how many of them do */
    final int[] accumulators;
    /* For each step that ends a stream, that stream's generator, and -1 for the others */
    final int[] stops;
    /* The steps that open a resource, and those that have their last value so far read */
    final boolean[] opens;
    final boolean[] latest;
    /* For each step, how many windows read its value once told the key of its item */
    final int[] windows;
    /* Which steps bring an item to a window as they complete */
    final boolean[] arrives;
    /* For each step that waits for another stream, itself and what comes after it in its item; null for the others */
    final BitSet[] after;
    /* For the first generator of each group of related streams, the group and all of its generators; null for the others */
    final Unit.Group[] groups;
    final int[][] generators;
    /* How many levels the flow's scopes have, the root one included */
    final int depth;

    /* For each step, the first step of the part of the flow it belongs to */
    final int[] parts;

    private final Map<NodeId, Integer> index = new HashMap<>();

    Layout(CompiledFlow flow)
    {
        this.flow = flow;
        List<NodeId> order = new ArrayList<>();
        Map<NodeId, Integer> levels = new HashMap<>();
        Map<NodeId, Integer> sizes = new HashMap<>();
        flatten(flow.order(), 0, order, levels, sizes);
        for (NodeId id : order)
            this.index.put(id, this.index.size());

        this.ids = order.toArray(NodeId[]::new);
        this.steps = order.stream().map(flow.steps()::get).toArray(Step[]::new);
        this.inputs = IntStream.range(0, this.ids.length).mapToObj(i -> this.steps[i].inputs().toArray(NodeId[]::new)).toArray(NodeId[][]::new);
        this.consumers = order.stream().mapToInt(flow::consumersOf).toArray();
        this.waiters = waiters(flow, order, this.index, (_, _) -> true);
        /* What waits for a whole stream goes on, whatever its items did */
        this.blocks = waiters(flow, order, this.index, (step, requirement) -> !(flow.goesOnWithout(step.id(), requirement.step()) || requirement instanceof Requirement.StreamClosed));
        this.onErrors = order.stream().map(flow.onErrors()::get).toArray(OnError[]::new);
        this.branches = Arrays.stream(this.onErrors).map(onError -> onError == null ? null : this.indices(onError.branches().stream().map(OnError.Branch::start))).toArray(int[][]::new);
        this.starts = order.stream().map(id -> flow.steps().get(id) instanceof Step.Caught ? new int[0][] : flow.branches().containsKey(id) ? flow.branches().get(id).stream().map(starts -> this.indices(starts.stream())).toArray(int[][]::new) : null).toArray(int[][][]::new);
        this.levels = order.stream().mapToInt(levels::get).toArray();
        this.segmentSizes = order.stream().mapToInt(id -> sizes.getOrDefault(id, 0)).toArray();
        this.stops = order.stream().mapToInt(id -> Optional.ofNullable(flow.stops().get(id)).map(this.index::get).orElse(-1)).toArray();
        var parts = flow.parts();
        this.parts = order.stream().mapToInt(id -> this.index.get(parts.get(id))).toArray();
        var windows = flow.windows();
        this.windows = order.stream().mapToInt(id -> windows.getOrDefault(id, 0)).toArray();
        this.depth = 1 + IntStream.range(0, this.ids.length).map(i -> this.levels[i] + (this.steps[i].startsStream() ? 1 : 0)).max().orElse(0);

        int size = order.size();
        this.streams = new int[size];
        this.folds = new int[size][0];
        this.accumulators = new int[size];
        this.opens = new boolean[size];
        this.latest = new boolean[size];
        this.arrives = new boolean[size];
        this.after = new BitSet[size];
        this.groups = new Unit.Group[size];
        this.generators = new int[size][];
        for (int i = 0; i < size; i++)
            this.addReads(i);
        for (Unit unit : flow.order())
        {
            if (unit instanceof Unit.Group group)
                this.addGroup(group);
        }
    }

    private int[] indices(Stream<NodeId> steps)
    {
        return steps.mapToInt(this.index::get).toArray();
    }

    int indexOf(NodeId id)
    {
        return this.index.get(id);
    }

    /**
     * @return the index after the last step of the generator's segment, which starts right after the generator
     */
    int endOf(int generator)
    {
        return generator + 1 + this.segmentSizes[generator];
    }

    /**
     * What a step does with the values of others, apart from its inputs.
     */
    private void addReads(int step)
    {
        this.opens[step] = Opening.isDoneBy(this.steps[step]);
        switch (this.steps[step]) {
            case Step.CombineSoFar(_, _, _, var read) -> this.latest[this.indexOf(read)] = true;
            case Step.ItemKey _ -> this.arrives[step] = true;
            case Step.AccumulateWindow(_, _, var input, _) -> this.arrives[this.indexOf(input)] = true;
            case Step.Accumulate(_, var actor, var stream) -> {
                int generator = this.indexOf(this.flow.generatorOf(stream).orElseThrow());
                this.streams[step] = generator;
                this.accumulators[this.indexOf(stream)]++;
                if (actor instanceof Folding<?, ?>)
                    this.folds[generator] = IntStream.concat(Arrays.stream(this.folds[generator]), IntStream.of(step)).toArray();
            }
            default -> {}
        }
    }

    private void addGroup(Unit.Group group)
    {
        int[] generators = group.segments().stream().mapToInt(segment -> this.indexOf(segment.generator())).toArray();
        this.groups[generators[0]] = group;
        this.generators[generators[0]] = generators;
        for (int generator : generators)
        {
            for (int i = generator + 1; i < this.endOf(generator); i++)
            {
                if (this.flow.requirements().get(this.ids[i]).stream().anyMatch(requirement -> requirement instanceof Requirement.Passed))
                    this.after[i] = this.after(i, generator + 1, this.endOf(generator));
            }
        }
    }

    /**
     * @return the step, and those of its item that wait for it, directly or not. A stream that the item starts comes with
     *         all of its steps as soon as one of them does: the loop runs it in one go
     */
    private BitSet after(int step, int from, int to)
    {
        var after = new BitSet();
        Queue<Integer> queue = new ArrayDeque<>(List.of(step));
        while (!queue.isEmpty())
        {
            int index = queue.poll();
            if (index < from || index >= to || after.get(index))
                continue;
            after.set(index);
            for (int waiting : this.waiters[index])
                queue.add(waiting);
            for (int i = from; i < to; i = this.endOf(i))
            {
                if (index >= i && index < this.endOf(i))
                    IntStream.range(i, this.endOf(i)).forEach(queue::add);
            }
        }
        return after;
    }

    /**
     * @param counts whether a step that has that requirement is one of those that wait
     * @return for each step, the indices of those that wait for it
     */
    private static int[][] waiters(CompiledFlow flow, List<NodeId> order, Map<NodeId, Integer> index, BiPredicate<Step, Requirement> counts)
    {
        Map<NodeId, List<Integer>> waiting = new HashMap<>();
        flow.requirements().forEach((step, requirements) -> {
            for (Requirement requirement : requirements)
            {
                if (counts.test(flow.steps().get(step), requirement))
                    waiting.computeIfAbsent(requirement.step(), _ -> new ArrayList<>()).add(index.get(step));
            }
        });
        return order.stream()
            .map(id -> waiting.getOrDefault(id, List.of()).stream().mapToInt(Integer::intValue).toArray())
            .toArray(int[][]::new)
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
}
