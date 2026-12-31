package com.noleme.flow.internal.model;

import com.noleme.flow.state.FlowFingerprint;
import com.noleme.flow.state.StepId;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * A flow compiled for execution, shared by every runtime.
 *
 * @param steps every step, by id
 * @param order the steps in an order that respects every requirement, each stream segment as one unit, nested within
 *              the segment of the stream that starts it
 * @param requirements for each step, what it waits for: its inputs, the steps it waits for through {@code waitFor(…)}, and the
 *                     steps that its error branches depend on. A step that can run after an interruption also waits for the time
 *                     of its item, and for the first steps of the error branches it belongs to. Each requirement is classified by
 *                     the scope it reaches
 * @param dependents for each step, the steps that wait for it
 * @param generators for each step that runs once per stream item, the generator of the innermost stream it runs in; a
 *                   generator maps to itself
 * @param enclosing for each generator of a stream started once per item of another stream, that other stream's
 *                  generator
 * @param consumers for each step, how many steps use its value, as an input or in the conditions of their error branches. Each of
 *                  them counts once, apart from a {@link Step.Match}, which isn't counted as it reads a value once per match
 * @param stops for each step that ends a stream by completing, that stream's generator
 * @param users for each stream without a life of its own, the streams that use it: those made from its items, those that wait
 *              for it or read its latest value, and those it ends. It ends once they have no use for it. A stream with a sink,
 *              an accumulation or any other step that nothing takes goes on to its own end, and isn't there
 * @param times for the generator of each stream that is given a time, the {@link Step.ItemTime} step that tells it. A stream
 *              made from the items of others takes its times from theirs, and isn't there
 * @param onErrors for each step whose failures don't all fail the run, how they are handled
 * @param branches for each step that can run after an interruption and belongs to error branches, one or several sets of branches,
 *                 identified by their first steps: the step only runs if all the branches of at least one set are used. A first
 *                 step is either a {@link Step.Caught}, or a {@link Step.FirstOf} that merges several branches into one, which is
 *                 used if it runs
 */
public record CompiledFlow(
    Map<NodeId, Step> steps,
    List<Unit> order,
    Map<NodeId, List<Requirement>> requirements,
    Map<NodeId, List<NodeId>> dependents,
    Map<NodeId, NodeId> generators,
    Map<NodeId, NodeId> enclosing,
    Map<NodeId, Integer> consumers,
    Map<NodeId, NodeId> stops,
    Map<NodeId, List<NodeId>> users,
    Map<NodeId, NodeId> times,
    Map<NodeId, OnError> onErrors,
    Map<NodeId, Set<Set<NodeId>>> branches
)
{
    public CompiledFlow
    {
        steps = Map.copyOf(steps);
        order = List.copyOf(order);
        requirements = Map.copyOf(requirements);
        dependents = Map.copyOf(dependents);
        generators = Map.copyOf(generators);
        enclosing = Map.copyOf(enclosing);
        consumers = Map.copyOf(consumers);
        stops = Map.copyOf(stops);
        users = Map.copyOf(users);
        times = Map.copyOf(times);
        onErrors = Map.copyOf(onErrors);
        branches = Map.copyOf(branches);
    }

    /**
     * @return the generator whose stream the step runs in, if it runs once per item
     */
    public Optional<NodeId> generatorOf(NodeId step)
    {
        return Optional.ofNullable(this.generators.get(step));
    }

    /**
     * @return the generator of the stream whose items start the generator's stream, if it isn't started once per run
     */
    public Optional<NodeId> enclosingOf(NodeId generator)
    {
        return Optional.ofNullable(this.enclosing.get(generator));
    }

    /**
     * @return how many steps use the step's value
     */
    public int consumersOf(NodeId step)
    {
        return this.consumers.getOrDefault(step, 0);
    }

    /**
     * @return whether the step runs once the required step has ended, even if the latter was skipped: this is the case if the step
     *         can run after an interruption, or if it only uses this value in the conditions of its error branches
     */
    public boolean goesOnWithout(NodeId step, NodeId required)
    {
        var onError = this.onErrors.get(step);
        return this.steps.get(step).goesOnAfterSkips() || onError != null && onError.isOnlyFor(required, this.steps.get(step));
    }

    /**
     * @return for each step whose value windows read, how many do: once each, at any time until they let go of it
     */
    public Map<NodeId, Integer> windows()
    {
        Map<NodeId, Integer> windows = new HashMap<>();
        for (Step step : this.steps.values())
        {
            switch (step) {
                case Step.Match(_, _, var left, var right, _, _) -> {
                    windows.merge(left.value(), 1, Integer::sum);
                    windows.merge(right.value(), 1, Integer::sum);
                }
                case Step.CombineWithin(_, _, _, var read, _, _) -> windows.merge(read.value(), 1, Integer::sum);
                default -> {}
            }
        }
        return windows;
    }

    /**
     * @return for each stream, those whose items have to be done before its own are, directly or not: those made from its
     *         items, and those that the items that read its values in a window come from. Empty if none reads any
     */
    public Map<NodeId, Set<NodeId>> followers()
    {
        Map<NodeId, Set<NodeId>> direct = new HashMap<>();
        boolean isAnyRead = false;
        for (Step step : this.steps.values())
        {
            if (step instanceof Step.Match || step instanceof Step.AccumulateWindow)
                step.inputs().forEach(input -> direct.computeIfAbsent(this.generators.get(input), _ -> new HashSet<>()).add(step.id()));
            if (step instanceof Step.CombineWithin(var id, _, _, var read, _, _))
            {
                direct.computeIfAbsent(this.generators.get(read.value()), _ -> new HashSet<>()).addAll(this.origins(id));
                isAnyRead = true;
            }
        }
        if (!isAnyRead)
            return Map.of();

        Map<NodeId, Set<NodeId>> all = new HashMap<>();
        direct.forEach((stream, others) -> {
            Deque<NodeId> left = new ArrayDeque<>(others);
            Set<NodeId> seen = new HashSet<>();
            while (!left.isEmpty())
            {
                NodeId other = left.poll();
                if (seen.add(other))
                    left.addAll(direct.getOrDefault(other, Set.of()));
            }
            all.put(stream, seen);
        });
        return all;
    }

    /**
     * @param step a step that runs once per item of a stream
     * @return the generated streams that those items come from: that stream, unless it's made from the items of others
     */
    public Set<NodeId> origins(NodeId step)
    {
        NodeId stream = this.generators.get(step);
        if (this.steps.get(stream) instanceof Step.Generate)
            return Set.of(stream);
        return this.steps.get(stream).inputs().stream()
            .flatMap(input -> this.origins(input).stream())
            .collect(Collectors.toSet())
        ;
    }

    /**
     * @return whether a stream is started once per item of another stream
     */
    public boolean nests()
    {
        return !this.enclosing.isEmpty();
    }

    /**
     * Splits the flow into independent parts. Two steps are in the same part if they are connected, directly or not: one of them
     * uses or waits for the value of the other, or their streams are related, e.g. by a window. Running a part never affects the
     * others.
     *
     * @return for each step, the first step of its part, according to the order of the flow
     */
    public Map<NodeId, NodeId> parts()
    {
        Map<NodeId, Set<NodeId>> connected = new HashMap<>();
        BiConsumer<NodeId, NodeId> connect = (one, other) -> {
            connected.computeIfAbsent(one, _ -> new HashSet<>()).add(other);
            connected.computeIfAbsent(other, _ -> new HashSet<>()).add(one);
        };
        this.requirements.forEach((step, required) -> required.forEach(requirement -> connect.accept(step, requirement.step())));
        for (Unit unit : this.order)
        {
            if (unit instanceof Unit.Group(var segments))
                segments.forEach(segment -> connect.accept(segments.getFirst().generator(), segment.generator()));
        }

        Map<NodeId, NodeId> parts = new HashMap<>();
        Unit.steps(this.order).forEach(first -> {
            Deque<NodeId> left = new ArrayDeque<>(List.of(first));
            while (!left.isEmpty())
            {
                NodeId step = left.poll();
                if (!parts.containsKey(step))
                {
                    parts.put(step, first);
                    left.addAll(connected.getOrDefault(step, Set.of()));
                }
            }
        });
        return parts;
    }

    /**
     * @return each step's position in the order, which is the same each time the same graph is built and compiled from the same
     *         nodes, unlike its id
     */
    public Map<NodeId, StepId> ranks()
    {
        Map<NodeId, StepId> ranks = new HashMap<>();
        Unit.steps(this.order).forEach(step -> ranks.put(step, new StepId(ranks.size())));
        return ranks;
    }

    /**
     * @return a hash of what each step is, what it takes, what it waits for and what it relates to, by rank
     */
    public FlowFingerprint fingerprint()
    {
        var ranks = this.ranks();
        var shape = Unit.steps(this.order)
            .map(id -> {
                var step = this.steps.get(id);
                var inputs = step.inputs().stream().map(input -> ranks.get(input).rank()).toList();
                var requirements = this.requirements.get(id).stream().map(requirement -> ranks.get(requirement.step()).rank()).sorted().toList();
                var related = Stream.concat(
                    switch (step) {
                        case Step.CombineSoFar(_, _, _, var latest) -> Stream.of(latest);
                        case Step.CombineWithin(_, _, _, var read, _, _) -> Stream.of(read.key());
                        default -> Stream.<NodeId>empty();
                    },
                    Stream.ofNullable(this.stops.get(id))
                ).map(other -> ranks.get(other).rank()).toList();
                return step.getClass().getSimpleName() + inputs + requirements + related;
            })
            .collect(Collectors.joining("\n"))
        ;
        try {
            var hash = MessageDigest.getInstance("SHA-256").digest(shape.getBytes(StandardCharsets.UTF_8));
            return new FlowFingerprint(HexFormat.of().formatHex(hash));
        }
        catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("every Java platform provides SHA-256", e);
        }
    }
}
