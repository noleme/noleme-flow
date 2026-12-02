package com.noleme.flow.internal;

import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.WriteableOutput;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;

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
    private final CompiledFlow flow;
    /* For each step, the steps that wait for it: those that consume its value, and those that ignore it */
    private final Map<NodeId, List<NodeId>> dataConsumers = new HashMap<>();
    /* For each step whose items a stream's accumulators read, how many of them do */
    private final Map<NodeId, Integer> accumulators = new HashMap<>();

    public SerialLoop(CompiledFlow flow)
    {
        this.flow = flow;
        flow.requirements().forEach((step, requirements) -> {
            for (Requirement requirement : requirements)
                this.dataConsumers.computeIfAbsent(requirement.step(), _ -> new ArrayList<>()).add(step);
        });
        flow.steps().values().forEach(step -> {
            if (step instanceof Step.Accumulate(_, _, var input))
                this.accumulators.merge(input, 1, Integer::sum);
        });
    }

    /**
     * @throws StepFailure as soon as an actor fails
     */
    public void run(Input input, WriteableOutput output) throws StepFailure
    {
        var run = new Run(input, output);
        for (Unit unit : this.flow.order())
        {
            switch (unit) {
                case Unit.Single(var step) -> this.runSingle(step, run);
                case Unit.Segment segment -> this.runSegment(segment, run);
            }
        }

        if (!run.heap.holdsRootValuesOnly())
            throw new IllegalStateException("Internal error: the run ended with values of stream items left");
    }

    private void runSingle(NodeId id, Run run) throws StepFailure
    {
        if (run.blocked.contains(id))
            return;

        Step step = this.flow.steps().get(id);
        List<Object> inputs = new ArrayList<>();
        if (step instanceof Step.Accumulate(_, _, var stream))
        {
            NodeId generator = this.flow.generatorOf(stream).orElseThrow();
            inputs.add(run.heap.consumeAll(stream, generator, Scope.ROOT, run.items.getOrDefault(generator, 0L)));
        }
        else {
            for (NodeId required : step.inputs())
                inputs.add(run.heap.consume(required, Scope.ROOT));
        }

        var slot = new Slot(id, Scope.ROOT);
        this.apply(StepExecution.execute(step, slot, inputs, run.input, Optional.empty()), run, run.blocked, Set.of());
    }

    /**
     * A segment whose generator is blocked doesn't start, and its generator isn't created. Its accumulators then receive
     * no items.
     */
    private void runSegment(Unit.Segment segment, Run run) throws StepFailure
    {
        NodeId generatorId = segment.generator();
        if (run.blocked.contains(generatorId))
            return;

        var step = (Step.Generate) this.flow.steps().get(generatorId);
        List<Object> generatorInputs = new ArrayList<>();
        for (NodeId required : step.inputs())
            generatorInputs.add(run.heap.consume(required, Scope.ROOT));

        Optional<Generator<?>> generator = Optional.empty();
        Set<NodeId> members = new HashSet<>(segment.steps());
        long index = 0;
        boolean hasNext = true;
        while (hasNext)
        {
            var scope = new Scope.Item(Scope.ROOT, generatorId, index);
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
                            run.heap.push(slot, value, this.flow.consumersOf(generatorId));
                            this.runItem(segment, scope, run, members);
                        }
                        index++;
                    }
                }
            }
        }
        run.items.put(generatorId, index);
    }

    private void runItem(Unit.Segment segment, Scope.Item scope, Run run, Set<NodeId> members) throws StepFailure
    {
        Set<NodeId> blocked = new HashSet<>();
        for (NodeId id : segment.steps())
        {
            if (run.blocked.contains(id) || blocked.contains(id))
                continue;

            Step step = this.flow.steps().get(id);
            List<Object> inputs = new ArrayList<>();
            for (NodeId required : step.inputs())
                inputs.add(run.heap.consume(required, scope));

            var slot = new Slot(id, scope);
            this.apply(StepExecution.execute(step, slot, inputs, run.input, Optional.empty()), run, blocked, members);
        }

        /* Values left in the item are inputs of blocked steps: only those its accumulators read are kept */
        this.retain(new Slot(segment.generator(), scope), run);
        for (NodeId id : segment.steps())
            this.retain(new Slot(id, scope), run);
    }

    private void retain(Slot slot, Run run)
    {
        run.heap.retain(slot, this.accumulators.getOrDefault(slot.step(), 0));
    }

    /**
     * @param blocked where to record the steps an interruption blocks
     * @param within when not empty, the steps an interruption may block, the rest of the run being out of its scope
     */
    private void apply(Outcome outcome, Run run, Set<NodeId> blocked, Set<NodeId> within) throws StepFailure
    {
        switch (outcome) {
            case Outcome.Completed(var slot, var value) -> {
                if (this.flow.steps().get(slot.step()) instanceof Step.Collect(_, var identifier, _))
                    run.output.set(identifier, value);
                run.heap.push(slot, value, this.flow.consumersOf(slot.step()));
            }
            case Outcome.Interrupted(var slot) -> this.block(slot.step(), blocked, within);
            case Outcome.Failed(var slot, var error) -> throw new StepFailure(slot, error);
            case Outcome.Generated(var slot, _, _, _) -> throw new IllegalStateException("Only a generator step generates: " + slot.step());
        }
    }

    private void block(NodeId interrupted, Set<NodeId> blocked, Set<NodeId> within)
    {
        Queue<NodeId> queue = new ArrayDeque<>(this.dataConsumers.getOrDefault(interrupted, List.of()));
        while (!queue.isEmpty())
        {
            NodeId id = queue.poll();
            if (this.flow.steps().get(id) instanceof Step.Accumulate)
                continue;
            if (!within.isEmpty() && !within.contains(id))
                continue;
            if (blocked.add(id))
                queue.addAll(this.dataConsumers.getOrDefault(id, List.of()));
        }
    }

    /**
     * The state of one run, owned by the calling thread.
     */
    private static final class Run
    {
        final Input input;
        final WriteableOutput output;
        final Heap heap = new Heap();
        final Set<NodeId> blocked = new HashSet<>();
        final Map<NodeId, Long> items = new HashMap<>();

        Run(Input input, WriteableOutput output)
        {
            this.input = input;
            this.output = output;
        }
    }
}
