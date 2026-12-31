package com.noleme.flow.impl.parallel.scheduler;

import com.noleme.flow.internal.definition.Folding;
import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Requirement;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.model.Unit;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * What the compiled flow says of its steps and its streams, laid out for the scheduler. It never changes during a run.
 */
final class Topology
{
    private final CompiledFlow flow;
    /* For each generator, what runs once per item of its stream; its steps, and the generators of the streams it starts */
    private final Map<NodeId, List<Unit>> units = new HashMap<>();
    private final Map<NodeId, List<NodeId>> members = new HashMap<>();
    private final Map<NodeId, List<NodeId>> nested = new HashMap<>();
    /* For each stream, those made from its items, directly or not */
    private final Map<NodeId, Set<NodeId>> derived = new HashMap<>();
    /* For each stream, the accumulators that take its items one by one, in the flow's order */
    private final Map<NodeId, List<NodeId>> folds = new HashMap<>();
    /* The steps that wait for another stream than their own to be past their item */
    private final Set<NodeId> waits;
    /* The steps that tell the time of an item, and those they need */
    private final Set<NodeId> telling = new HashSet<>();
    private final boolean mayHoldItems;
    private final boolean hasBranches;

    Topology(CompiledFlow flow)
    {
        this.flow = Objects.requireNonNull(flow, "flow cannot be null");
        Unit.segments(flow.order()).forEach(this::add);
        Unit.steps(flow.order()).map(flow.steps()::get).forEach(step -> {
            if (step instanceof Step.Accumulate(var id, Folding<?, ?> _, var input))
                this.folds.computeIfAbsent(flow.generatorOf(input).orElseThrow(), _ -> new ArrayList<>()).add(id);
        });
        this.waits = flow.requirements().entrySet().stream()
            .filter(step -> step.getValue().stream().anyMatch(requirement -> requirement instanceof Requirement.Passed))
            .map(Map.Entry::getKey)
            .collect(Collectors.toUnmodifiableSet())
        ;
        /* From the last step to the first: each comes after those it needs */
        for (NodeId step : Unit.steps(flow.order()).toList().reversed())
        {
            if (flow.steps().get(step) instanceof Step.ItemTime)
                this.telling.add(step);
            if (this.telling.contains(step))
                flow.requirements().get(step).stream().filter(Requirement.SameScope.class::isInstance).map(Requirement::step).forEach(this.telling::add);
        }
        this.hasBranches = flow.steps().values().stream().anyMatch(Step.Caught.class::isInstance);
        this.mayHoldItems = this.hasWaits() || flow.steps().values().stream().anyMatch(step -> step instanceof Step.Generate generate && generate.lane().isPresent());
    }

    private void add(Unit.Segment segment)
    {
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

    CompiledFlow flow()
    {
        return this.flow;
    }

    Step stepOf(Slot slot)
    {
        return this.flow.steps().get(slot.step());
    }

    /**
     * @return what runs once per item of the generator's stream
     */
    List<Unit> unitsOf(NodeId generator)
    {
        return this.units.get(generator);
    }

    /**
     * @return the steps that run once per item of the generator's stream, and not in a stream that the item starts
     */
    List<NodeId> stepsOf(NodeId generator)
    {
        return this.members.get(generator);
    }

    /**
     * @return the generators of the streams that an item of the generator's stream starts
     */
    List<NodeId> startedBy(NodeId generator)
    {
        return this.nested.get(generator);
    }

    /**
     * @return the streams made from the items of the generator's, directly or not
     */
    Set<NodeId> derivedFrom(NodeId generator)
    {
        return this.derived.get(generator);
    }

    /**
     * @return the slots of the accumulators that take the items of a stream one by one
     */
    List<Slot> foldsOf(StreamKey stream)
    {
        return this.folds.getOrDefault(stream.generator(), List.of()).stream().map(step -> new Slot(step, stream.parent())).toList();
    }

    int maxParallelism(NodeId generator)
    {
        return switch (this.flow.steps().get(generator)) {
            case Step.Generate(_, _, _, var maxParallelism, _) -> maxParallelism;
            case Step.Match(_, _, _, _, _, var maxParallelism) -> maxParallelism;
            default -> 1;
        };
    }

    /**
     * @return whether the stream has a generator to activate: otherwise, it's made from the items of others
     */
    boolean isGenerated(NodeId generator)
    {
        return this.flow.steps().get(generator) instanceof Step.Generate;
    }

    /**
     * @return whether the slot runs once the required slot has ended, even if the latter was skipped
     */
    boolean goesOnWithout(Slot slot, Slot required)
    {
        return this.flow.goesOnWithout(slot.step(), required.step());
    }

    /**
     * @return whether the slot is the first one of an error branch, which only has a value if the step before it fails
     */
    boolean startsBranch(Slot slot)
    {
        return this.hasBranches && this.stepOf(slot) instanceof Step.Caught;
    }

    /**
     * @param isTaken tells whether an error branch is used, based on its first slot, which has already ended
     * @return whether the slot can run after an interruption, but belongs to error branches that aren't used
     */
    boolean isOutOfBranch(Slot slot, Predicate<Slot> isTaken)
    {
        var branches = this.flow.branches().get(slot.step());
        return branches != null && branches.stream().noneMatch(starts -> starts.stream()
            .map(start -> new Slot(start, slot.scope().ancestor(this.flow.generatorOf(start))))
            .allMatch(isTaken)
        );
    }

    /**
     * @return whether an item may be open and not run: it waits for another stream, or for its turn
     */
    boolean mayHoldItems()
    {
        return this.mayHoldItems;
    }

    /**
     * @return whether the time of an item depends on the step, which doesn't wait for the item's turn: the stream would get no
     *         further than the first item that waits
     */
    boolean tellsTime(NodeId step)
    {
        return this.telling.contains(step);
    }

    /**
     * @return whether some steps wait for other streams than their own
     */
    boolean hasWaits()
    {
        return !this.waits.isEmpty();
    }

    /**
     * @return whether the slot waits for another stream than its own to be past its item
     */
    boolean waitsForStreams(Slot slot)
    {
        return this.waits.contains(slot.step());
    }

    /**
     * The first slot of an item made from those of other streams isn't one: it runs in its item, as any other.
     */
    boolean isActivation(Slot slot)
    {
        return slot.scope() instanceof Scope.Item item && item.generator().equals(slot.step()) && this.isGenerated(slot.step());
    }

    /**
     * A generator activation waits in the scope its stream runs within, any other slot in its own scope.
     */
    Scope waitsIn(Slot slot)
    {
        return this.isActivation(slot) ? ((Scope.Item) slot.scope()).parent() : slot.scope();
    }

    /**
     * A generator's requirements are met once, before its first activation.
     */
    List<Requirement> requirements(Slot slot)
    {
        if (slot.scope() instanceof Scope.Item(_, _, var index) && this.isActivation(slot) && index > 0)
            return List.of();
        return this.flow.requirements().get(slot.step());
    }

    /**
     * @return the instance of the generator's stream seen from {@code scope}: the one started in the scope among
     *         {@code scope} and those enclosing it that the generator's stream runs within
     */
    StreamKey streamSeenFrom(Scope scope, NodeId generator)
    {
        return new StreamKey(generator, scope.ancestor(this.flow.enclosingOf(generator)));
    }

    /**
     * @return the stream whose items an accumulator's slot reads
     */
    StreamKey accumulatedBy(Slot slot)
    {
        return this.streamSeenFrom(slot.scope(), this.flow.generatorOf(this.stepOf(slot).inputs().getFirst()).orElseThrow());
    }
}
