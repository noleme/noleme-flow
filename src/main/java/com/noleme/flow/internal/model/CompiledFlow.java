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
 * @param requirements for each step, what it waits for: its inputs, the steps it waits for through {@code waitFor(…)}, those that
 *                     its error branches depend on, and, if it could go on before, the time of its item and what starts the
 *                     error branches it's in, each classified by the scope it reaches
 * @param dependents for each step, the steps that wait for it
 * @param generators for each step that runs once per stream item, the generator of the innermost stream it runs in; a
 *                   generator maps to itself
 * @param enclosing for each generator of a stream started once per item of another stream, that other stream's
 *                  generator
 * @param consumers for each step, how many steps take its value, as an input or for the conditions of their error branches, once
 *                  each. A {@link Step.Match} isn't one: it takes a value as many times as it has matches
 * @param stops for each step that ends a stream by completing, that stream's generator
 * @param users for each stream without a life of its own, the streams that use it: those made from its items, those that wait
 *              for it or read its latest value, and those it ends. It ends once they have no use for it. A stream with a sink,
 *              an accumulation or any other step that nothing takes goes on to its own end, and isn't there
 * @param times for the generator of each stream that is given a time, the {@link Step.ItemTime} step that tells it. A stream
 *              made from the items of others takes its times from theirs, and isn't there
 * @param onErrors for each step whose failures don't all fail the run, what becomes of them
 * @param branches for each step that goes on after skips, and is in error branches, what starts those: it only runs if all the
 *                 starts of one of the sets are taken. Each is a {@link Step.Caught}, or a {@link Step.FirstOf} that is also there,
 *                 which is taken if it runs: branches meet there, and go on as one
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
     * @return how many steps take the step's value
     */
    public int consumersOf(NodeId step)
    {
        return this.consumers.getOrDefault(step, 0);
    }

    /**
     * @return whether a step that waits for another runs once that one has ended, even if it was skipped: either it goes on with
     *         what there is, or it only has a use for that value if it fails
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
     * @return for each step, the first one of its part of the flow, in the order: the steps that it is connected to, by what they
     *         take, wait for or read. What runs in one part never changes anything in another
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
