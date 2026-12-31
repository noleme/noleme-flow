package com.noleme.flow.impl.parallel.scheduler;

import com.noleme.flow.DeadLetter;
import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Pipe;
import com.noleme.flow.PipelineOptions;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.actor.generator.Rewindable;
import com.noleme.flow.compiler.RunningFlow;
import com.noleme.flow.impl.pipeline.SerialRun;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.internal.compiler.Compiler;
import com.noleme.flow.internal.execution.Generators;
import com.noleme.flow.internal.execution.Outcome;
import com.noleme.flow.internal.execution.Restarts;
import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.execution.StepExecution;
import com.noleme.flow.internal.execution.StepFailure;
import com.noleme.flow.internal.heap.Heap;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.internal.model.EventTime;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Requirement;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.model.Unit;
import com.noleme.flow.internal.watch.Watch;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.OutputMap;
import com.noleme.flow.listener.FlowEvent;
import com.noleme.flow.node.Node;
import com.noleme.flow.stream.StreamAccumulator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntSupplier;
import java.util.function.IntUnaryOperator;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.noleme.flow.interruption.InterruptionException.interrupt;

/**
 * Replays representative flows in many orders of events, the way a loop would drive the scheduler: it executes each
 * dispatched slot with inputs from a heap it keeps, then hands the outcomes back in an order of its choosing. The
 * scheduler's invariants are checked after every event, and every run must collect what {@code SerialLoop} collects. What
 * related streams compute depends on the order: {@code SerialLoop} then follows the order of the run, when turns can.
 * Small flows are run in every order, larger ones in seeded random orders.
 */
/* Only there to stop a hang: the slowest of these takes 20 s on a laptop, and about three times that on a busy CI runner */
@Timeout(300)
class SchedulerReplayTest
{
    private static final int SEEDS = 300;

    /* Each case stays small enough to run every order: about 104,000 orders in all, 45,000 of them on nested streams */
    @Test
    void testSmallFlowsInEveryOrder() throws Exception
    {
        long runs = 0;
        for (Case flow : List.of(
            Case.of("orders", OptionalInt.empty(), orders(2, 1)),
            Case.of("orders", OptionalInt.of(2), orders(2, 2)),
            Case.of("blocked-diamond", OptionalInt.empty(), blocked(2), diamond()),
            Case.of("empty-direct", OptionalInt.empty(), emptyJoin(2), direct(2, 2)),
            Case.of("waiting-stream", OptionalInt.of(3), waitingStream(2, 2)),
            Case.of("lost-join-diamond", OptionalInt.empty(), lostJoin(2, 2), diamond()),
            Case.of("failures-diamond", OptionalInt.empty(), failures(2, 2), diamond()),
            Case.of("failures", OptionalInt.of(3), failures(3, 2)),
            Case.of("two-accumulators", OptionalInt.empty(), twoAccumulators(2, 2)),
            Case.of("nested-join", OptionalInt.of(2), nestedJoin(2, 2)),
            Case.of("nested-wait", OptionalInt.empty(), nestedWait(2)),
            Case.of("three-levels", OptionalInt.of(2), threeLevels(List.of(List.of(List.of(1, 2), List.of()), List.of()), 2)),
            Case.of("nested-failures", OptionalInt.of(3), nestedFailures(2, 2))
        ))
        {
            var orders = new Exhaustive();
            do {
                new Replay(flow, orders, () -> Integer.MAX_VALUE, "order " + orders.choices).run();
                runs++;
            }
            while (orders.next());
        }
        Assertions.assertTrue(runs > 100_000, "only " + runs + " orders were run");
    }

    /* What goes on after a skipped step runs once, whichever of the steps it depends on ends last */
    @Test
    void testGoingOnInEveryOrder() throws Exception
    {
        long runs = 0;
        for (Case flow : List.of(
            Case.of("fallbacks", OptionalInt.empty(), fallbacks(2, 2)),
            Case.of("fallbacks", OptionalInt.of(2), fallbacks(3, 2)),
            Case.of("branches", OptionalInt.empty(), branches(2, 2)),
            Case.of("branches", OptionalInt.of(2), branches(3, 2)),
            Case.of("nested-fallbacks", OptionalInt.of(2), nestedFallbacks(2, 2)),
            Case.of("timed-fallbacks", OptionalInt.of(2), timedFallbacks(2, 2)),
            Case.of("timed-accumulations", OptionalInt.of(2), timedAccumulations(2, 2)),
            Case.of("error-branches", OptionalInt.empty(), errorBranches(3, 2)),
            Case.of("error-branches", OptionalInt.of(2), errorBranches(4, 2)),
            Case.of("error-branches-once", OptionalInt.empty(), errorBranchesOnce()),
            Case.of("error-joins", OptionalInt.empty(), errorJoins(1, 1)),
            Case.of("error-joins", OptionalInt.of(2), errorJoins(3, 2)),
            Case.of("timed-error-branches", OptionalInt.of(2), timedErrorBranches(3, 2)),
            Case.of("error-conditions", OptionalInt.empty(), errorConditions(2, 2)),
            Case.of("error-conditions", OptionalInt.of(2), errorConditions(3, 2)),
            Case.of("match-conditions", OptionalInt.of(2), matchConditions(2, 2)),
            Case.modelled("abandoned", OptionalInt.of(2), abandonedFallbacks(2)),
            Case.modelled("abandoned-accumulations", OptionalInt.of(2), abandonedAccumulations(1)).inBatchesOf(1)
        ))
        {
            var orders = new Exhaustive();
            long before = runs;
            do {
                new Replay(flow, orders, () -> Integer.MAX_VALUE, "order " + orders.choices).run();
                runs++;
            }
            while (orders.next() && runs - before < 5_000);
            Assertions.assertTrue(runs - before > 1, flow.name() + " has a single order");
        }
        Assertions.assertTrue(runs > 10_000, "only " + runs + " orders were run");
    }

    /* Every item and every stream holds something to close: what waits for them waits for that too. About 105,000 orders */
    @Test
    void testClosingsInEveryOrder() throws Exception
    {
        long runs = 0;
        for (Case flow : List.of(
            Case.of("orders", OptionalInt.of(2), orders(2, 1)),
            Case.of("direct", OptionalInt.empty(), direct(2, 2)),
            Case.of("empty", OptionalInt.empty(), emptyJoin(2)),
            Case.of("two-accumulators", OptionalInt.empty(), twoAccumulators(2, 2)),
            Case.of("nested-wait", OptionalInt.of(2), nestedWait(2)),
            Case.of("failures", OptionalInt.of(2), failures(2, 2)),
            Case.modelled("signal", OptionalInt.empty(), signal(2, 1)),
            Case.modelled("latest", OptionalInt.of(2), latest(1, 2, 1, 1))
        ))
        {
            var orders = new Exhaustive();
            do {
                new Replay(flow, orders, () -> Integer.MAX_VALUE, "order " + orders.choices, InstantSource.system(), _ -> true).run();
                runs++;
            }
            while (orders.next());
        }
        Assertions.assertTrue(runs > 100_000, "only " + runs + " orders were run");
    }

    @Test
    void testFlowsInSeededOrders() throws Exception
    {
        for (int parallelism : List.of(1, 4))
        {
            for (OptionalInt maxConcurrency : List.of(OptionalInt.empty(), OptionalInt.of(1), OptionalInt.of(3)))
            {
                Case all = Case.of(
                    "all", maxConcurrency,
                    orders(8, parallelism), blocked(6), diamond(), emptyJoin(parallelism), direct(6, parallelism), waitingStream(6, parallelism), lostJoin(6, parallelism),
                    twoAccumulators(6, parallelism), nested(4, 5, parallelism), threeLevels(List.of(List.of(List.of(1, 2), List.of()), List.of(List.of(3))), parallelism),
                    fallbacks(6, parallelism), branches(6, parallelism), nestedFallbacks(4, parallelism), timedFallbacks(6, parallelism), timedAccumulations(6, parallelism),
                    errorBranches(8, parallelism), errorBranchesOnce(), timedErrorBranches(8, parallelism), errorConditions(8, parallelism), matchConditions(6, parallelism)
                );
                Case failing = Case.of("failures", maxConcurrency, orders(6, parallelism), failures(6, parallelism), nestedFailures(4, parallelism));
                for (Case flow : List.of(all, failing))
                {
                    for (int seed = 0; seed < SEEDS; seed++)
                    {
                        replay(flow, seed, "parallelism " + parallelism + ", seed " + seed);
                    }
                }
            }
        }
    }

    /* Which items of one stream meet which of another depends on the order: each is checked against its own. About 85,000 orders */
    @Test
    void testRelatedStreamsInEveryOrder() throws Exception
    {
        long runs = 0;
        for (Case flow : List.of(
            Case.inTurns("signal", OptionalInt.empty(), signal(3, 1)),
            Case.inTurns("latest", OptionalInt.empty(), latest(2, 2, 1, 1)),
            Case.inTurns("latest-unordered", OptionalInt.empty(), latest(2, 2, 1, 2)),
            Case.inTurns("signal-latest", OptionalInt.empty(), signalAndLatest(1, 1, 1, 1)),
            Case.inTurns("signal-latest-capped", OptionalInt.of(2), signalAndLatest(2, 1, 1, 1)),
            Case.modelled("signal-parallel", OptionalInt.empty(), signal(3, 2)),
            Case.modelled("latest-parallel", OptionalInt.empty(), latest(2, 2, 2, 2)),
            Case.modelled("own-signal", OptionalInt.empty(), ownSignal(4, 2)),
            Case.modelled("chain", OptionalInt.of(2), chain(2, 1)),
            Case.modelled("late-start", OptionalInt.of(2), lateStart(2)),
            Case.modelled("two-served", OptionalInt.of(2), twoServed(1, 1))
        ))
        {
            var orders = new Exhaustive();
            long before = runs;
            do {
                new Replay(flow, orders, () -> Integer.MAX_VALUE, "order " + orders.choices).run();
                runs++;
            }
            while (orders.next());
            Assertions.assertTrue(runs - before > 1, flow.name() + " has a single order");
        }
        Assertions.assertTrue(runs > 80_000, "only " + runs + " orders were run");
    }

    @Test
    void testRelatedStreamsInSeededOrders() throws Exception
    {
        for (OptionalInt maxConcurrency : List.of(OptionalInt.empty(), OptionalInt.of(1), OptionalInt.of(3)))
        {
            for (Case flow : List.of(
                Case.inTurns("signal-latest", maxConcurrency, signalAndLatest(8, 6, 1, 1)),
                Case.inTurns("signal-latest-unordered", maxConcurrency, signalAndLatest(8, 6, 1, 4)),
                Case.modelled("all", maxConcurrency, signalAndLatest(8, 6, 4, 4), ownSignal(6, 4), chain(5, 4), lateStart(4), twoServed(5, 4), nested(2, 3, 4))
            ))
            {
                for (int seed = 0; seed < SEEDS; seed++)
                {
                    replay(flow, seed, "seed " + seed);
                }
            }
        }
    }

    /* Timed streams that end: what comes out is the same in every order, apart from its own order. About 33,000 orders */
    @Test
    void testTimedStreamsInEveryOrder() throws Exception
    {
        long runs = 0;
        for (Case flow : List.of(
            Case.of("window-join", OptionalInt.empty(), windowJoin(2, 1, 1)),
            Case.of("window-join-parallel", OptionalInt.of(2), windowJoin(2, 1, 2)),
            Case.of("wait", OptionalInt.empty(), windowWait(2, 2)),
            Case.of("wait-parallel", OptionalInt.of(2), windowWait(1, 2)),
            Case.modelled("signal", OptionalInt.of(2), stoppedWindow(2)),
            Case.modelled("latest", OptionalInt.of(2), latestOfKey(2, 1, 1)),
            Case.modelled("latest-parallel", OptionalInt.of(2), latestOfKey(2, 2, 1)),
            Case.modelled("latest-before", OptionalInt.of(2), latestOfKey(2, 2, 0)),
            Case.modelled("latest-of-all", OptionalInt.of(2), latestOfAll(2, 2)),
            Case.modelled("all", OptionalInt.of(2), allOfKey(2, 1, 1)),
            Case.modelled("all-parallel", OptionalInt.of(2), allOfKey(2, 2, 1)),
            Case.modelled("all-before", OptionalInt.of(2), allOfKey(2, 2, 0)),
            Case.modelled("so-far", OptionalInt.empty(), soFarOfKey(2, 1, 1)),
            Case.modelled("so-far-parallel", OptionalInt.of(2), soFarOfKey(2, 2, 0))
        ))
        {
            var orders = new Exhaustive();
            long before = runs;
            do {
                new Replay(flow, orders, () -> Integer.MAX_VALUE, "order " + orders.choices).run();
                runs++;
            }
            while (orders.next());
            Assertions.assertTrue(runs - before > 1, flow.name() + " has a single order");
        }
        Assertions.assertTrue(runs > 30_000, "only " + runs + " orders were run");
    }

    /* Items with the same key run one at a time, in order, whatever else happens in their stream */
    @Test
    void testLanesInEveryOrder() throws Exception
    {
        long runs = 0;
        for (Case flow : List.of(
            Case.of("lanes", OptionalInt.empty(), lanes(4, 2, 2)),
            Case.of("lanes-capped", OptionalInt.of(2), lanes(4, 2, 3)),
            Case.of("single-lane", OptionalInt.empty(), lanes(4, 1, 2)),
            Case.of("nested-lanes", OptionalInt.of(3), nestedLanes(2, 3)),
            Case.of("lanes-window-join", OptionalInt.of(2), lanesJoin(3, 2)),
            Case.of("lanes-going-on", OptionalInt.of(2), lanesGoingOn(3, 3)),
            Case.of("lanes-conditions", OptionalInt.of(2), lanesConditions(3, 3)),
            Case.modelled("lanes-latest", OptionalInt.of(2), lanesLatest(3, 2))
        ))
        {
            var orders = new Exhaustive();
            long before = runs;
            do {
                new Replay(flow, orders, () -> Integer.MAX_VALUE, "order " + orders.choices).run();
                runs++;
            }
            while (orders.next() && runs - before < 60_000);
            Assertions.assertTrue(runs - before > 1, flow.name() + " has a single order");
        }
        Assertions.assertTrue(runs > 10_000, "only " + runs + " orders were run");
    }

    @Test
    void testLanesInSeededOrders() throws Exception
    {
        for (OptionalInt maxConcurrency : List.of(OptionalInt.empty(), OptionalInt.of(1), OptionalInt.of(3)))
        {
            /* Enough items in a lane for the stream to stop being read */
            var all = Case.modelled("all", maxConcurrency, lanes(60, 3, 2), lanes(40, 1, 2), nestedLanes(4, 5), lanesJoin(8, 3), lanesLatest(8, 3), lanesGoingOn(8, 3), lanesConditions(8, 3));
            for (int seed = 0; seed < SEEDS; seed++)
                replay(all, seed, "seed " + seed);
        }
    }

    /* Whenever the run is asked to end, the parts in which nothing was dispatched are skipped, and the others are complete */
    @Test
    void testEndingAtAnyMoment() throws Exception
    {
        var parts = partsToEnd();
        var related = relatedPartsToEnd();
        int leftOut = 0;
        int whole = 0;
        for (OptionalInt maxConcurrency : List.of(OptionalInt.empty(), OptionalInt.of(1), OptionalInt.of(3)))
        {
            /* Every part is among the first ones at some point */
            for (int turn = 0; turn < parts.size(); turn += 4)
            {
                Collections.rotate(parts, 4);
                Collections.rotate(related, 4);
                for (Case flow : List.of(Case.of("all", maxConcurrency, parts.toArray(Part[]::new)), Case.modelled("related", maxConcurrency, related.toArray(Part[]::new))))
                {
                    for (int endsAfter = 0; endsAfter < (maxConcurrency.isEmpty() ? 2 : 40); endsAfter++)
                    {
                        for (int seed = 0; seed < 3; seed++)
                        {
                            var random = new Random(seed);
                            var replay = new Replay(flow, random::nextInt, () -> Integer.MAX_VALUE, "ends after " + endsAfter + " events, seed " + seed);
                            replay.endsAfter = endsAfter;
                            replay.run();
                            leftOut += replay.partsLeftOut();
                            whole += replay.startedParts.size();
                        }
                    }
                }
            }
        }
        Assertions.assertTrue(leftOut > 1_000 && whole > 1_000, leftOut + " parts were skipped, and " + whole + " were complete");
    }

    /* The same with the actual pipeline runtime, which has a single order: a listener asks the run to end after a given step */
    @Test
    void testEndingThePipelineAtAnyMoment() throws Exception
    {
        int leftOut = 0;
        int whole = 0;
        for (List<Part> parts : List.of(partsToEnd(), relatedPartsToEnd()))
        {
            for (int turn = 0; turn < parts.size(); turn += 4)
            {
                Collections.rotate(parts, 4);
                var all = Case.of("all", OptionalInt.empty(), parts.toArray(Part[]::new));
                var nodes = parts.stream().flatMap(part -> part.nodes().stream()).toArray(Node[]::new);
                /* The names of the values that each part of the flow collects */
                var collected = all.flow().steps().values().stream()
                    .flatMap(step -> step instanceof Step.Collect(var id, var name, _) && all.expected().has(name) ? Stream.of(Map.entry(all.flow().parts().get(id), name)) : Stream.empty())
                    .collect(Collectors.groupingBy(Map.Entry::getKey, Collectors.mapping(Map.Entry::getValue, Collectors.toSet())))
                ;
                for (int endsAfter = 1; endsAfter < 150; endsAfter += 3)
                {
                    int last = endsAfter;
                    var steps = new AtomicInteger();
                    var run = new CompletableFuture<RunningFlow>();
                    run.complete(Flow.createPipeline(new PipelineOptions().withListener(event -> {
                        if (event instanceof FlowEvent.StepRan && steps.incrementAndGet() == last)
                            run.join().end();
                    }), nodes).start());
                    var output = run.join().output();

                    for (var names : collected.values())
                    {
                        var present = names.stream().filter(output::has).collect(Collectors.toSet());
                        Assertions.assertTrue(present.isEmpty() || present.equals(names), () -> "only " + present + " of " + names + " when the run ends after " + last + " steps");
                        for (String name : present)
                            Assertions.assertEquals(all.expected().get(name), output.get(name), () -> name + " when the run ends after " + last + " steps");
                        leftOut += present.isEmpty() ? 1 : 0;
                        whole += present.isEmpty() ? 0 : 1;
                    }
                }
            }
        }
        Assertions.assertTrue(leftOut > 1_000 && whole > 1_000, leftOut + " parts were skipped, and " + whole + " were complete");
    }

    private static List<Part> partsToEnd()
    {
        return new ArrayList<>(List.of(
            orders(3, 2), blocked(3), diamond(), emptyJoin(2), direct(3, 2), waitingStream(3, 2), lostJoin(3, 2), twoAccumulators(3, 2), nested(2, 2, 2),
            fallbacks(3, 2), branches(3, 2), nestedFallbacks(2, 2), timedFallbacks(3, 2), timedAccumulations(3, 2), folds(20, 2), nestedFolds(2, 20, 2),
            errorBranches(4, 2), errorBranchesOnce(), timedErrorBranches(4, 2), errorConditions(4, 2), matchConditions(3, 2)
        ));
    }

    private static List<Part> relatedPartsToEnd()
    {
        return new ArrayList<>(List.of(
            signalAndLatest(4, 3, 2, 2), ownSignal(4, 2), chain(3, 2), lateStart(2), twoServed(3, 2), windowJoin(3, 3, 2), windowWait(3, 3), stoppedWindow(3),
            latestOfKey(3, 2, 1), allOfKey(3, 2, 1), soFarOfKey(3, 2, 1), latestOfAll(3, 2), abandonedFallbacks(3), abandonedAccumulations(3), lanesJoin(3, 2)
        ));
    }

    /* Accumulators that take items one by one get each of them once, in order, whatever happens meanwhile */
    @Test
    void testFoldsInEveryOrder() throws Exception
    {
        long runs = 0;
        for (int batch : List.of(1, 2))
        {
            for (Case flow : List.of(
                Case.of("folds", OptionalInt.empty(), folds(4, 2)),
                Case.of("folds-capped", OptionalInt.of(2), folds(5, 3)),
                Case.of("bare-folds", OptionalInt.empty(), bareFolds(4, 2)),
                Case.of("nested-folds", OptionalInt.of(2), nestedFolds(2, 2, 2)),
                Case.of("nested-folds-one", OptionalInt.empty(), nestedFolds(2, 3, 1)),
                Case.of("folds-at-rest", OptionalInt.of(2), foldsAtRest(3, 2, 2)),
                Case.of("folded-join", OptionalInt.of(2), foldedJoin(2, 2)),
                Case.of("folded-lanes", OptionalInt.empty(), foldedLanes(5, 2, 2)),
                Case.of("failing-folds", OptionalInt.empty(), failingFolds(3, 2))
            ))
            {
                var orders = new Exhaustive();
                long before = runs;
                int batches = 0;
                do {
                    var replay = new Replay(flow.inBatchesOf(batch), orders, () -> Integer.MAX_VALUE, "batches of " + batch + ", order " + orders.choices);
                    replay.run();
                    batches += replay.batches;
                    runs++;
                }
                while (orders.next() && runs - before < 10_000);
                Assertions.assertTrue(runs - before > 1, flow.name() + " has a single order");
                Assertions.assertTrue(batches > 0, flow.name() + " only had last batches");
            }
        }
        Assertions.assertTrue(runs > 50_000, "only " + runs + " orders were run");
    }

    @Test
    void testFoldsInSeededOrders() throws Exception
    {
        for (int batch : List.of(1, 3, 16))
        {
            for (OptionalInt maxConcurrency : List.of(OptionalInt.empty(), OptionalInt.of(1), OptionalInt.of(3)))
            {
                var all = Case.of("all", maxConcurrency,
                    folds(80, 4), bareFolds(60, 3), nestedFolds(4, 40, 3), foldsAtRest(20, 12, 3), foldedJoin(20, 3), foldedLanes(60, 3, 3)
                ).inBatchesOf(batch);
                for (int seed = 0; seed < SEEDS / 3; seed++)
                    replay(all, seed, "batches of " + batch + ", seed " + seed);
            }
        }
    }

    /* What starts over loses nothing, and what was given before it doesn't count any more */
    @Test
    void testRestartsInEveryOrder() throws Exception
    {
        long runs = 0;
        for (Supplier<Restarted> flow : List.<Supplier<Restarted>>of(
            () -> restartedAlone(OptionalInt.empty(), 3, 2),
            () -> restartedAlone(OptionalInt.of(2), 4, 3),
            () -> restartedThenEnded(OptionalInt.empty(), 3),
            () -> restartedNested(OptionalInt.of(2), 2, 2),
            () -> restartedJoin(OptionalInt.of(2), 2, 1, 1),
            () -> restartedJoin(OptionalInt.empty(), 2, 1, 1),
            () -> restartedLatest(OptionalInt.of(2), 2, 1, 1),
            () -> restartedWindow(OptionalInt.of(2), 3, 2)
        ))
        {
            var orders = new Exhaustive();
            long before = runs;
            do {
                flow.get().replay(orders, "order " + orders.choices);
                runs++;
            }
            while (orders.next() && runs - before < 5_000);
            Assertions.assertTrue(runs - before > 1, "a single order");
        }
        Assertions.assertTrue(runs > 10_000, "only " + runs + " orders were run");
    }

    @Test
    void testRestartsInSeededOrders() throws Exception
    {
        for (OptionalInt maxConcurrency : List.of(OptionalInt.empty(), OptionalInt.of(1), OptionalInt.of(3)))
        {
            for (int seed = 0; seed < SEEDS; seed++)
            {
                for (Restarted flow : List.of(
                    restartedAlone(maxConcurrency, 12, 4),
                    restartedThenEnded(maxConcurrency, 4),
                    restartedNested(maxConcurrency, 3, 6),
                    restartedJoin(maxConcurrency, 8, 8, 3),
                    restartedLatest(maxConcurrency, 8, 8, 3),
                    restartedWindow(maxConcurrency, 12, 3)
                ))
                {
                    flow.replay(new Random(seed)::nextInt, "seed " + seed);
                }
            }
        }
    }

    private static Restarted restartedAlone(OptionalInt maxConcurrency, int items, int parallelism)
    {
        var written = new ArrayList<String>();
        var all = Flow.stream(() -> new Sharing(2).of(items, items / 2)).setMaxParallelism(parallelism).pipe(i -> i).sink(i -> written.add("" + i));
        /* Each once: none is left in progress when it starts over */
        return new Restarted(Case.checkedApart(maxConcurrency, all), () -> Assertions.assertEquals(IntStream.range(0, items).mapToObj(String::valueOf).toList(), written.stream().sorted(Comparator.comparing(Integer::valueOf)).toList()));
    }

    /* The third item ends the stream, as its generator is about to say to start over again */
    private static Restarted restartedThenEnded(OptionalInt maxConcurrency, int parallelism)
    {
        var written = new ArrayList<Integer>();
        var all = Flow.stream(() -> new Sharing(2).of(5, 1, 3)).setMaxParallelism(parallelism);
        all.until(all, i -> i == 2).sink(written::add);
        return new Restarted(Case.checkedApart(maxConcurrency, all), () -> Assertions.assertEquals(List.of(0, 1, 2), written.stream().sorted().toList()));
    }

    private static Restarted restartedNested(OptionalInt maxConcurrency, int streams, int items)
    {
        var written = new ArrayList<String>();
        var all = Flow.stream(() -> new IterableGenerator<>(range(streams))).setMaxParallelism(2)
            .stream(i -> new Sharing(1).of(items, 1 + i % items)).sink(i -> written.add("" + i));
        return new Restarted(Case.checkedApart(maxConcurrency, all), () -> Assertions.assertEquals(streams * items, written.size()));
    }

    private static Restarted restartedJoin(OptionalInt maxConcurrency, int left, int right, int parallelism)
    {
        var written = new HashSet<String>();
        var shared = new Sharing(2);
        var read = tens(() -> shared.of(right), parallelism);
        var all = tens(() -> shared.of(left, left / 2), parallelism)
            .join(Window.within(Duration.ofMillis(10), read).on(_ -> 0, _ -> 0), (l, r) -> l + "&" + r)
            .sink(written::add)
        ;
        return new Restarted(Case.checkedApart(maxConcurrency, all), () -> Assertions.assertEquals(
            IntStream.range(0, left).boxed().flatMap(l -> IntStream.range(0, right).filter(r -> Math.abs(l - r) <= 1).mapToObj(r -> l + "&" + r)).collect(Collectors.toSet()),
            written
        ));
    }

    private static Restarted restartedLatest(OptionalInt maxConcurrency, int left, int right, int parallelism)
    {
        var written = new HashSet<String>();
        var shared = new Sharing(2);
        var read = tens(() -> shared.of(right, right / 2), parallelism);
        var all = tens(() -> shared.of(left, left / 2), parallelism)
            .join(Window.before(Duration.ofMillis(1000), read).latest().on(_ -> 0, _ -> 0), (l, r) -> l + ">" + r.orElse(-1))
            .sink(written::add)
        ;
        return new Restarted(Case.checkedApart(maxConcurrency, all), () -> Assertions.assertEquals(
            IntStream.range(0, left).mapToObj(l -> l + ">" + Math.min(l, right - 1)).collect(Collectors.toSet()),
            written
        ));
    }

    private static Restarted restartedWindow(OptionalInt maxConcurrency, int items, int parallelism)
    {
        var written = new HashMap<Instant, List<Integer>>();
        var all = tens(() -> new Sharing(2).of(items, items / 2), parallelism)
            .accumulate(Window.tumbling(Duration.ofMillis(20)), (Instant start, Collection<Integer> values) -> Map.entry(start, List.copyOf(values)))
            /* The first one has all of them */
            .sink(window -> written.putIfAbsent(window.getKey(), window.getValue().stream().sorted().toList()))
        ;
        return new Restarted(Case.checkedApart(maxConcurrency, all), () -> Assertions.assertEquals(
            IntStream.range(0, items).boxed().collect(Collectors.groupingBy(i -> Instant.ofEpochMilli(i / 2 * 20))),
            written
        ));
    }

    /* An item every 10 ms */
    private static FlowOut<Integer> tens(Supplier<Restarting> generator, int parallelism)
    {
        return Flow.stream(generator::get).setMaxParallelism(parallelism).timed(i -> Instant.ofEpochMilli(i * 10L), Watermarks.bounded(Duration.ZERO));
    }

    private static Part lanes(int items, int lanes, int parallelism)
    {
        var name = "lanes-" + items + "-" + lanes;
        var all = Flow.stream(() -> new IterableGenerator<>(range(items))).setMaxParallelism(parallelism, i -> i % lanes).name(name + "-gen")
            .pipe(i -> i + 1).name(name + "-pipe")
            .accumulate(List::copyOf).name(name)
            .collect(name)
        ;

        return new Part(List.of(all), List.of(name));
    }

    /**
     * Streams within the items of another, all of them with lanes.
     */
    private static Part nestedLanes(int outerItems, int innerItems)
    {
        var all = Flow.stream(() -> new IterableGenerator<>(range(outerItems))).setMaxParallelism(2, _ -> "one").name("lanes-outer")
            .stream(i -> new IterableGenerator<>(range(innerItems).stream().map(k -> 10 * i + k).toList())).setMaxParallelism(2, k -> k % 2).name("lanes-inner")
            .pipe(k -> k + 1).name("lanes-inner-pipe")
            .accumulate(List::copyOf).name("lanes-inner-all")
            .accumulate(List::copyOf).name("lanes-outer-all")
            .collect("lanes-outer-all")
        ;

        return new Part(List.of(all), List.of("lanes-outer-all"));
    }

    /**
     * What a join makes has the lanes of its left side.
     */
    private static Part lanesJoin(int items, int parallelism)
    {
        var all = Flow.stream(() -> new IterableGenerator<>(range(items))).setMaxParallelism(parallelism, i -> i % 2).name("lanes-left-gen")
            .timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO)).name("lanes-left")
            .join(Window.within(Duration.ZERO, timed("lanes-right", items, 1)).on(i -> i, i -> i), Integer::sum).setMaxParallelism(parallelism).name("lanes-join")
            .accumulate(Set::copyOf).name("lanes-joined")
            .collect("lanes-joined")
        ;

        return new Part(List.of(all), List.of("lanes-joined"));
    }

    /**
     * Items of a single lane, each waiting for another stream after a step of its own.
     */
    private static Part lanesLatest(int items, int parallelism)
    {
        var all = Flow.stream(() -> new IterableGenerator<>(range(items))).setMaxParallelism(parallelism, _ -> "one").name("lanes-reader-gen")
            .timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO)).name("lanes-reader")
            .pipe(i -> i).name("lanes-reader-pipe")
            .join(new Window.OfValues<>(Duration.ofSeconds(1), Duration.ofSeconds(1), timed("lanes-other", items, 1)).latest().on(_ -> 0, _ -> 0), (i, latest) -> i * 10 + latest.orElse(0)).name("lanes-read")
            .accumulate(Set::copyOf).name("lanes-all-read")
            .collect("lanes-all-read")
        ;

        return new Part(List.of(all), List.of("lanes-all-read"));
    }

    /**
     * Items of a single lane that wait for another stream, apart from one, which is left out before and goes on after: each
     * still comes in its turn.
     */
    private static Part lanesGoingOn(int items, int parallelism)
    {
        var numbers = Flow.stream(() -> new IterableGenerator<>(range(items))).setMaxParallelism(parallelism, _ -> "one").name("lanes-on-gen");
        int[] next = { 1 };
        var all = numbers.interruptIf(i -> i == 2).name("lanes-on-cut")
            .timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO)).name("lanes-on-time")
            .pipe(i -> i).name("lanes-on-pipe")
            .waitFor(Window.after(Duration.ofSeconds(1), timed("lanes-on-other", items, 1))).name("lanes-on-wait")
            .or(numbers).name("lanes-on")
            .pipe(i -> {
                Assertions.assertEquals(next[0], i, "out of turn");
                next[0] = i % items + 1;
                return i;
            }).name("lanes-on-check")
            .accumulate(List::copyOf).name("lanes-on-all")
            .collect("lanes-on-all")
        ;

        return new Part(List.of(all), List.of("lanes-on-all"));
    }

    /**
     * Items of a single lane, whose failures depend on a step that waits for another stream. An item for which this step is skipped
     * still has to wait for its turn, even though none of the following steps can run after an interruption. The steps that the time
     * of an item depends on don't wait for this turn.
     */
    private static Part lanesConditions(int items, int parallelism)
    {
        List<FlowOut<DeadLetter<Integer>>> errors = new ArrayList<>();
        int[] next = { 1 };
        var numbers = Flow.stream(() -> new IterableGenerator<>(range(items))).setMaxParallelism(parallelism, _ -> "one").name("lanes-if-gen");
        var waited = numbers.interruptIf(i -> i == 2).name("lanes-if-cut")
            .timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO)).name("lanes-if-time")
            .onError(numbers.pipe(i -> i > 0).name("lanes-if-known"), known -> known, _ -> {})
            .waitFor(Window.after(Duration.ofSeconds(1), timed("lanes-if-other", items, 1))).name("lanes-if-wait")
        ;
        var passed = numbers.pipe(i -> {
                Assertions.assertEquals(next[0], i, "out of turn");
                next[0] = i % items + 1;
                if (i % 3 != 0)
                    throw new IOException("unreachable");
                return i;
            }).name("lanes-if")
            .onError(waited, _ -> true, errors::add)
            .onError(errors::add)
        ;

        return new Part(List.of(
            passed.accumulate(List::copyOf).collect("lanes-if-passed"),
            errors.get(0).pipe(DeadLetter::value).accumulate(List::copyOf).collect("lanes-if-taken"),
            errors.get(1).pipe(DeadLetter::value).accumulate(List::copyOf).collect("lanes-if-left")
        ), List.of("lanes-if-passed", "lanes-if-taken", "lanes-if-left"));
    }

    /**
     * Two accumulators that take the same items one by one, one of which leaves some out, beside one that takes them all at once,
     * and a step that waits for the stream.
     */
    private static Part folds(int items, int parallelism)
    {
        var clean = Flow.from(() -> range(items)).name("fold-source")
            .stream(Skipping::new).setMaxParallelism(parallelism).name("fold-gen")
            .interruptIf(i -> i % 5 == 0).name("fold-cut")
        ;
        var one = folded(clean).name("fold-one");
        var odds = clean.accumulate(() -> 0, (sum, i) -> {
            if (i % 2 == 0)
                throw interrupt();
            return sum + i;
        }).name("fold-odds");
        var whole = clean.accumulate(List::copyOf).name("fold-whole");
        var after = Flow.from(() -> "after").name("fold-after").waitFor(clean).name("fold-wait");

        return new Part(
            List.of(one.collect("fold-one"), odds.collect("fold-odds"), whole.collect("fold-whole"), after.collect("fold-after")),
            List.of("fold-one", "fold-odds", "fold-whole", "fold-after")
        );
    }

    /**
     * A stream that feeds an accumulator directly, one that has no item, and one that never starts, which a step waits for.
     */
    private static Part bareFolds(int items, int parallelism)
    {
        var direct = folded(Flow.stream(() -> new IterableGenerator<>(range(items))).setMaxParallelism(parallelism).name("bare-gen")).name("bare");
        var empty = folded(Flow.stream(() -> new IterableGenerator<>(range(0))).name("bare-empty-gen")).name("bare-empty");
        var never = Flow.from(() -> range(items)).name("bare-never-source").interruptIf(_ -> true).name("bare-never-cut").stream(IterableGenerator::new).name("bare-never-gen");
        var after = Flow.from(() -> "after").name("bare-after").waitFor(never).name("bare-wait");

        return new Part(
            List.of(direct.collect("bare"), empty.collect("bare-empty"), folded(never).name("bare-never").collect("bare-never"), after.collect("bare-after")),
            List.of("bare", "bare-empty", "bare-never", "bare-after")
        );
    }

    /**
     * Accumulators that take the items of each instance of a stream one by one, and what they make too. Each outer item waits for
     * its inner stream.
     */
    private static Part nestedFolds(int outerItems, int innerItems, int parallelism)
    {
        var outer = Flow.stream(() -> new IterableGenerator<>(range(outerItems))).setMaxParallelism(parallelism).name("fold-outer");
        var inner = outer.stream(i -> new IterableGenerator<>(range(innerItems).stream().map(k -> 10 * i + k).toList())).setMaxParallelism(parallelism).name("fold-inner")
            .pipe(k -> k).name("fold-inner-pipe")
        ;
        var all = folded(outer.waitFor(inner).name("fold-outer-wait").join(folded(inner).name("fold-each"), List::of).name("fold-pair")).name("fold-all");

        return new Part(List.of(all.collect("fold-all")), List.of("fold-all"));
    }

    /**
     * Items that wait for another stream, while an accumulator takes those of a stream of their own one by one. Those that go on
     * first are given in order all the same.
     */
    private static Part foldsAtRest(int items, int others, int parallelism)
    {
        var numbers = timed("rest-gen", items, parallelism);
        var each = folded(numbers.stream(i -> new IterableGenerator<>(List.of(i, i * 10))).name("rest-inner")).name("rest-each");
        var all = folded(numbers.interruptIf(i -> i == 2).name("rest-cut")
            .waitFor(Window.within(Duration.ofSeconds(1), timed("rest-other", others, 1))).name("rest-wait")
            .or(numbers).name("rest-or")
            .join(each, List::of).name("rest-pair")
        ).name("rest-all");

        return new Part(List.of(all.collect("rest-all")), List.of("rest-all"));
    }

    /**
     * Two related streams that both have an accumulator taking their items one by one: neither has to wait for the other's.
     */
    private static Part foldedJoin(int items, int parallelism)
    {
        var left = timed("fold-left", items, parallelism);
        var right = timed("fold-right", items, parallelism);
        var joined = left.join(Window.within(Duration.ofSeconds(1), right).on(_ -> 0, _ -> 0), (l, r) -> l * 10 + r).setMaxParallelism(parallelism).name("fold-join");
        var all = joined.accumulate(TreeSet<Integer>::new, (seen, match) -> {
            seen.add(match);
            return seen;
        }).name("fold-joined");

        return new Part(
            List.of(all.collect("fold-joined"), folded(left).name("fold-lefts").collect("fold-lefts"), folded(right).name("fold-rights").collect("fold-rights")),
            List.of("fold-joined", "fold-lefts", "fold-rights")
        );
    }

    private static Part foldedLanes(int items, int lanes, int parallelism)
    {
        var all = folded(Flow.stream(() -> new IterableGenerator<>(range(items))).setMaxParallelism(parallelism, i -> i % lanes).name("fold-lanes-gen").pipe(i -> i + 1).name("fold-lanes-pipe")).name("fold-lanes");

        return new Part(List.of(all.collect("fold-lanes")), List.of("fold-lanes"));
    }

    /**
     * An accumulator that fails on one of its items, and one that can't start.
     */
    private static Part failingFolds(int items, int parallelism)
    {
        var numbers = Flow.stream(() -> new IterableGenerator<>(range(items))).setMaxParallelism(parallelism).name("fold-failing-gen");
        var late = numbers.accumulate(() -> 0, (sum, i) -> {
            if (i == items)
                throw new IllegalStateException("fold failure");
            return sum + i;
        }).name("fold-failing");
        var atOnce = numbers.accumulate(() -> { throw interrupt(); }, (sum, _) -> sum).name("fold-not-starting");

        return new Part(List.of(late.collect("fold-failing"), atOnce.collect("fold-not-starting")), List.of());
    }

    private static <T> StreamAccumulator<T, List<T>> folded(FlowOut<T> node)
    {
        return node.accumulate(ArrayList::new, (all, item) -> {
            all.add(item);
            return all;
        });
    }

    /**
     * Two timed streams, joined, whose matches are accumulated by window.
     */
    private static Part windowJoin(int items, int labels, int parallelism)
    {
        var all = timed("join-left", items, parallelism)
            .join(Window.within(Duration.ofSeconds(1), timed("join-right", labels, parallelism)).on(_ -> 0, _ -> 0), (left, right) -> left * 10 + right).setMaxParallelism(parallelism).name("join")
            .accumulate(Window.tumbling(Duration.ofSeconds(2)), (start, matches) -> start + " " + Set.copyOf(matches)).name("join-windows")
            .accumulate(List::copyOf).name("join-all")
            .collect("join-all")
        ;

        return new Part(List.of(all), List.of("join-all"));
    }

    /**
     * A stream whose items wait for another one, with a stream of their own after the wait.
     */
    private static Part windowWait(int items, int others)
    {
        var all = timed("wait-gen", items, 1)
            .waitFor(Window.within(Duration.ofSeconds(1), timed("wait-other", others, 2))).name("wait")
            .stream(i -> new IterableGenerator<>(List.of(i))).name("wait-nested")
            .accumulate(List::copyOf).name("wait-each")
            .accumulate(Set::copyOf).name("wait-all")
            .collect("wait-all")
        ;

        return new Part(List.of(all), List.of("wait-all"));
    }

    /**
     * A join and a wait that a third stream may cut short.
     */
    private static Part stoppedWindow(int items)
    {
        var control = Flow.stream(() -> new IterableGenerator<>(range(1))).name("stop-control");
        var others = Flow.stream(() -> new IterableGenerator<>(range(items))).name("stop-other-gen").until(control, _ -> true).timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO)).name("stop-other");
        var all = timed("stop-gen", 1, 1)
            .waitFor(Window.within(Duration.ofSeconds(0), others)).name("stop-wait")
            .join(Window.within(Duration.ofSeconds(1), others).on(_ -> 0, _ -> 0), (left, right) -> left * 10 + right).name("stop-join")
            .accumulate(Set::copyOf).name("stop-all")
            .collect("stop-all")
        ;

        return new Part(List.of(all), List.of("stop-all"));
    }

    /**
     * Items that read the latest value of their key, up to {@code after} seconds after their own time.
     */
    private static Part latestOfKey(int items, int parallelism, int after)
    {
        var all = timed("key-gen", items, parallelism)
            .join(new Window.OfValues<>(Duration.ofSeconds(1), Duration.ofSeconds(after), timed("key-other", items, 1)).latest().on(_ -> 0, _ -> 0), (i, latest) -> i * 10 + latest.orElse(0)).name("key-join")
            .accumulate(Set::copyOf).name("key-all")
            .collect("key-all")
        ;

        return new Part(List.of(all), List.of("key-all"));
    }

    /**
     * The same, with all of its values.
     */
    private static Part allOfKey(int items, int parallelism, int after)
    {
        var all = timed("every-gen", items, parallelism)
            .join(new Window.OfValues<>(Duration.ofSeconds(1), Duration.ofSeconds(after), timed("every-other", items, 1)).all().on(_ -> 0, _ -> 0), (i, read) -> i + " " + read).name("every-join")
            .accumulate(Set::copyOf).name("every")
            .collect("every")
        ;

        return new Part(List.of(all), List.of("every"));
    }

    /**
     * The same, with what is there as each item reads.
     */
    private static Part soFarOfKey(int items, int parallelism, int after)
    {
        var all = timed("so-far-gen", items, parallelism)
            .join(new Window.OfValues<>(Duration.ofSeconds(1), Duration.ofSeconds(after), timed("so-far-other", items, 1)).soFar().on(_ -> 0, _ -> 0), (i, last) -> i * 10 + last.orElse(0)).name("so-far-join")
            .accumulate(Set::copyOf).name("so-far-all")
            .collect("so-far-all")
        ;

        return new Part(List.of(all), List.of("so-far-all"));
    }

    /**
     * Items that read the last value up to their own time.
     */
    private static Part latestOfAll(int items, int parallelism)
    {
        var all = timed("of-all-gen", items, parallelism)
            .join(Window.latest(timed("of-all-other", items, 1)), (i, latest) -> i * 10 + latest.orElse(0)).name("of-all-join")
            .accumulate(Set::copyOf).name("of-all")
            .collect("of-all")
        ;

        return new Part(List.of(all), List.of("of-all"));
    }

    /**
     * Integers from 1 on, whose times are as many seconds.
     */
    private static Pipe<Integer, Integer> timed(String name, int items, int parallelism)
    {
        return Flow.stream(() -> new IterableGenerator<>(range(items))).setMaxParallelism(parallelism).name(name + "-gen")
            .timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO)).name(name)
        ;
    }

    /**
     * A stream that the second item of another one ends.
     */
    private static Part signal(int items, int parallelism)
    {
        var control = Flow.stream(() -> new IterableGenerator<>(range(2))).name("signal-control");
        var all = Flow.stream(() -> new IterableGenerator<>(range(items))).setMaxParallelism(parallelism).name("signal-gen")
            .until(control, i -> i == 2)
            .pipe(i -> i * 10).name("signal-pipe")
            .accumulate(List::copyOf).name("signal-all")
            .collect("signal-all")
        ;

        return new Part(List.of(all), List.of("signal-all"));
    }

    /**
     * Items that read the latest value of a step of another stream.
     */
    private static Part latest(int items, int statuses, int parallelism, int statusParallelism)
    {
        var status = Flow.stream(() -> new IterableGenerator<>(range(statuses))).setMaxParallelism(statusParallelism).name("status-gen").pipe(i -> i * 100).name("status");
        var all = Flow.stream(() -> new IterableGenerator<>(range(items))).setMaxParallelism(parallelism).name("latest-gen")
            .join(Window.soFar(status), (i, latest) -> i + latest.orElse(0)).name("latest-join")
            .accumulate(List::copyOf).name("latest-all")
            .collect("latest-all")
        ;

        return new Part(List.of(all), List.of("latest-all"));
    }

    /**
     * Both at once, from two streams. An interrupted item of the one that is read leaves the value before it.
     */
    private static Part signalAndLatest(int items, int statuses, int parallelism, int statusParallelism)
    {
        var control = Flow.stream(() -> new IterableGenerator<>(range(2))).name("both-control");
        var status = Flow.stream(() -> new IterableGenerator<>(range(statuses))).setMaxParallelism(statusParallelism).name("both-status-gen").interruptIf(i -> i == 3).name("both-status");
        var all = Flow.stream(() -> new IterableGenerator<>(range(items))).setMaxParallelism(parallelism).name("both-gen")
            .until(control, i -> i == 2)
            .join(Window.soFar(status), (i, latest) -> i * 100 + latest.orElse(0)).name("both-join")
            .accumulate(List::copyOf).name("both-all")
            .collect("both-all")
        ;

        return new Part(List.of(all), List.of("both-all"));
    }

    /**
     * A stream that one of its own items ends, while later ones may be open.
     */
    private static Part ownSignal(int items, int parallelism)
    {
        var numbers = Flow.stream(() -> new IterableGenerator<>(range(items))).setMaxParallelism(parallelism).name("own-gen");
        var all = numbers.until(numbers, i -> i == 2).accumulate(List::copyOf).name("own-all").collect("own-all");

        return new Part(List.of(all), List.of("own-all"));
    }

    /**
     * A stream that serves another only through a third, which reads the generated values directly.
     */
    private static Part chain(int items, int parallelism)
    {
        var far = Flow.stream(() -> new IterableGenerator<>(range(items))).setMaxParallelism(parallelism).name("far-gen");
        var near = Flow.stream(() -> new IterableGenerator<>(range(items))).setMaxParallelism(parallelism).name("near-gen")
            .join(Window.soFar(far), (i, latest) -> i * 10 + latest.orElse(0)).name("near")
        ;
        var all = Flow.stream(() -> new IterableGenerator<>(range(1))).setMaxParallelism(parallelism).name("chain-gen")
            .join(Window.soFar(near), (i, latest) -> i * 100 + latest.orElse(0)).name("chain-join")
            .accumulate(List::copyOf).name("chain-all")
            .collect("chain-all")
        ;

        return new Part(List.of(all), List.of("chain-all"));
    }

    /**
     * A stream that may be ended before its input is there, and one that never starts, which a third only serves.
     */
    private static Part lateStart(int parallelism)
    {
        var control = Flow.stream(() -> new IterableGenerator<>(range(1))).name("late-control");
        var late = Flow.from(() -> range(2)).name("late-source")
            .stream(IterableGenerator::new).setMaxParallelism(parallelism).name("late-gen")
            .until(control, _ -> true)
            .accumulate(List::copyOf).name("late-all")
            .collect("late-all")
        ;
        var useless = Flow.stream(() -> new IterableGenerator<>(range(1))).name("useless-control");
        var never = Flow.from(() -> range(2)).name("never-source").interruptIf(_ -> true).name("never-cut")
            .stream(IterableGenerator::new).name("never-gen")
            .until(useless, _ -> true)
            .accumulate(List::copyOf).name("never-all")
            .collect("never-all")
        ;

        return new Part(List.of(late, never), List.of("late-all", "never-all"));
    }

    /**
     * A stream that serves two others, and has a consumer of its own in neither.
     */
    private static Part twoServed(int items, int parallelism)
    {
        var status = Flow.stream(() -> new IterableGenerator<>(range(items + 1))).setMaxParallelism(parallelism).name("served-status");
        List<Node> nodes = new ArrayList<>();
        for (String name : List.of("left", "right"))
        {
            nodes.add(Flow.stream(() -> new IterableGenerator<>(range(name.equals("left") ? 1 : items))).setMaxParallelism(parallelism).name(name + "-gen")
                .join(Window.soFar(status), (i, latest) -> i * 100 + latest.orElse(0)).name(name + "-join")
                .accumulate(List::copyOf).name(name + "-all")
                .collect(name + "-all")
            );
        }

        return new Part(nodes, List.of("left-all", "right-all"));
    }

    /**
     * A split by interruption with a single-value join, after a generator that interrupts mid-stream and at the end of
     * its input, and a step that waits for the stream's rejects, a sink.
     */
    private static Part orders(int items, int parallelism)
    {
        var factor = Flow.from(() -> 10).name("factor");
        var clean = Flow.from(() -> range(items)).name("rows")
            .stream(Skipping::new).setMaxParallelism(parallelism).name("gen")
            .pipe(i -> i).name("clean")
        ;
        var rejects = clean.interruptIf(i -> i % 2 == 0).name("odd").accumulate(List::copyOf).name("rejects").collect("rejects");
        var sales = clean.interruptIf(i -> i % 2 == 1).name("even")
            .join(factor, (i, f) -> i * f).name("priced")
            .accumulate(SchedulerReplayTest::sum).name("sales")
            .collect("sales")
        ;
        var audit = Flow.from(() -> "audited").name("audit").waitFor(rejects).name("audit-wait");

        return new Part(List.of(rejects, sales, audit.collect("audit")), List.of("rejects", "sales", "audit"));
    }

    /**
     * A stream whose generator's input is interrupted, and a step that waits for a step that interruption blocks: it is
     * blocked too.
     */
    private static Part blocked(int items)
    {
        var cut = Flow.from(() -> range(items)).name("blocked-source").interruptIf(_ -> true).name("cut");
        var count = cut.stream(IterableGenerator::new).name("blocked-gen").pipe(i -> i).name("blocked-pipe").accumulate(Collection::size).name("blocked-count").collect("blocked-count");
        var waitsForBlocked = Flow.from(() -> "ran").name("waits-for-blocked-source").waitFor(cut.pipe(List::size).name("cut-size")).name("waits-for-blocked");

        return new Part(List.of(count, waitsForBlocked.collect("waits-for-blocked")), List.of("blocked-count", "waits-for-blocked"));
    }

    /**
     * A step skipped once for all, whose fallback every item reads, and items that are skipped one by one.
     */
    private static Part fallbacks(int items, int parallelism)
    {
        var once = Flow.from(() -> 1).name("optional").interruptIf(_ -> true).name("optional-cut").pipe(i -> i).name("optional-pipe");
        var all = Flow.from(() -> range(items)).name("fallback-source")
            .stream(IterableGenerator::new).setMaxParallelism(parallelism).name("fallback-gen")
            .interruptIf(i -> i == 1).name("fallback-cut")
            .orElse(() -> 100).name("fallback")
            .join(once.orElse(() -> 1_000).name("fallback-once"), Integer::sum).name("fallback-join")
            .accumulate(List::copyOf).name("fallback-all")
            .collect("fallback-all")
        ;

        return new Part(List.of(all), List.of("fallback-all"));
    }

    /**
     * Two branches of each item, one of which is skipped, that come back together.
     */
    private static Part branches(int items, int parallelism)
    {
        var numbers = Flow.from(() -> range(items)).name("branches-source").stream(IterableGenerator::new).setMaxParallelism(parallelism).name("branches-gen");
        var all = numbers.interruptIf(i -> i % 2 == 0).name("odd")
            .or(numbers.interruptIf(i -> i % 2 != 0).name("even-cut").pipe(i -> i * 10).name("even")).name("either")
            .accumulate(List::copyOf).name("branches-all")
            .collect("branches-all")
        ;
        var neither = Flow.from(() -> 1).name("first").interruptIf(_ -> true).name("first-cut")
            .or(Flow.from(() -> 2).name("second").interruptIf(_ -> true).name("second-cut")).name("neither")
            .collect("neither")
        ;

        return new Part(List.of(all, neither), List.of("branches-all", "neither"));
    }

    /**
     * Streams started by items that go on, whose own items go on with a value of theirs.
     */
    private static Part nestedFallbacks(int items, int parallelism)
    {
        var outer = Flow.from(() -> range(items)).name("outer-source")
            .stream(IterableGenerator::new).setMaxParallelism(parallelism).name("outer-gen")
            .interruptIf(i -> i == 0).name("outer-cut")
        ;
        var all = outer.orElse(() -> 2).name("outer-fallback")
            .stream(i -> new IterableGenerator<>(range(i))).setMaxParallelism(parallelism).name("inner-gen")
            .interruptIf(i -> i == 1).name("inner-cut")
            .or(outer.pipe(i -> i + 10).name("outer-pipe")).name("inner-or")
            .orElse(() -> 100).name("inner-fallback")
            .accumulate(SchedulerReplayTest::sum).name("inner-sum")
            .accumulate(List::copyOf).name("outer-all")
            .collect("outer-all")
        ;

        return new Part(List.of(all), List.of("outer-all"));
    }

    /**
     * Items that go on without a value from outside of their stream, whether they have a time yet or not, accumulated by window. The
     * second one never has any.
     */
    private static Part timedFallbacks(int items, int parallelism)
    {
        return windowed("timed-fallback", withoutTheirValue("timed-fallback", items, parallelism).orElse(() -> 100).name("timed-fallback"));
    }

    /**
     * As {@link #timedFallbacks}, with a stream that none of the items starts, and that each accumulates.
     */
    private static Part timedAccumulations(int items, int parallelism)
    {
        return windowed("timed-sizes", withoutTheirValue("timed-sizes", items, parallelism)
            .stream(i -> new IterableGenerator<>(range(i))).name("timed-sizes-nested")
            .accumulate(Collection::size).name("timed-sizes"));
    }

    /**
     * Items that can fail in two ways, each of which has its own error branch. These branches have steps that run after an
     * interruption, start a stream or merge back into the main flow. None of them run for an item that doesn't fail, or that fails
     * the other way.
     */
    private static Part errorBranches(int items, int parallelism)
    {
        List<FlowOut<DeadLetter<Integer>>> errors = new ArrayList<>();
        var numbers = Flow.from(() -> range(items)).name("errors-source").stream(IterableGenerator::new).setMaxParallelism(parallelism).name("errors-gen")
            .pipe(SchedulerReplayTest::failingInTwoWays).name("errors-fail")
            .onError(IOException.class, errors::add)
            .onError(errors::add)
        ;
        var first = errors.get(0).pipe(DeadLetter::value).interruptIf(i -> i == 3).orElse(() -> 100);
        var second = errors.get(1).pipe(DeadLetter::value);
        var sums = second.stream(i -> new IterableGenerator<>(range(i))).accumulate(SchedulerReplayTest::sum);

        return new Part(List.of(
            numbers.or(first).or(second).accumulate(List::copyOf).collect("errors-all"),
            first.accumulate(List::copyOf).collect("errors-first"),
            first.or(second.interrupt()).orElse(() -> 1_000).accumulate(List::copyOf).collect("errors-either"),
            sums.accumulate(List::copyOf).collect("errors-sums")
        ), List.of("errors-all", "errors-first", "errors-either", "errors-sums"));
    }

    /**
     * The same outside of a stream, where nothing clears the state of a branch that isn't used: one step fails, and another doesn't.
     */
    private static Part errorBranchesOnce()
    {
        List<Node> ends = new ArrayList<>();
        List<String> names = new ArrayList<>();
        for (int value : List.of(3, 5))
        {
            var step = Flow.from(() -> value).name("once-" + value).pipe(SchedulerReplayTest::failingInTwoWays).name("once-fail-" + value).onError(errors -> {
                ends.add(errors.interrupt().orElse(() -> new DeadLetter<>(100, null)).pipe(DeadLetter::value).collect("once-fallback-" + value));
                ends.add(errors.stream(letter -> new IterableGenerator<>(range(letter.value()))).accumulate(SchedulerReplayTest::sum).collect("once-sum-" + value));
            });
            ends.add(step.orElse(() -> 1_000).collect("once-" + value));
            names.add("once-" + value);
            if (value == 3)
                names.addAll(List.of("once-fallback-3", "once-sum-3"));
        }
        return new Part(ends, names);
    }

    /**
     * Failures that are joined with another value of their item, which is skipped, possibly long before the step fails. The steps
     * that can run after this interruption only do so for the items that failed, on either side of the join.
     */
    private static Part errorJoins(int items, int parallelism)
    {
        List<FlowOut<DeadLetter<Integer>>> errors = new ArrayList<>();
        var numbers = Flow.from(() -> range(items)).name("joins-source").stream(IterableGenerator::new).setMaxParallelism(parallelism).name("joins-gen");
        numbers.pipe(SchedulerReplayTest::failingInTwoWays).name("joins-fail").onError(IOException.class, errors::add).onError(errors::add);
        var skipped = numbers.interrupt();
        var sizes = skipped.waitFor(errors.get(0)).stream(i -> new IterableGenerator<>(range(i))).accumulate(Collection::size);

        return new Part(List.of(
            errors.get(0).join(skipped, (_, i) -> i).orElse(() -> 100).accumulate(List::copyOf).collect("joins-left"),
            skipped.join(errors.get(1), (i, _) -> i).orElse(() -> 1_000).accumulate(List::copyOf).collect("joins-right"),
            errors.get(0).join(errors.get(1), (_, _) -> 0).orElse(() -> 0).accumulate(List::copyOf).collect("joins-both"),
            sizes.accumulate(List::copyOf).collect("joins-sizes")
        ), List.of("joins-left", "joins-right", "joins-both", "joins-sizes"));
    }

    /**
     * Failures that keep the time of their item, and have their own windows.
     */
    private static Part timedErrorBranches(int items, int parallelism)
    {
        List<FlowOut<DeadLetter<Integer>>> errors = new ArrayList<>();
        var numbers = timed("timed-errors", items, parallelism).pipe(SchedulerReplayTest::failingInTwoWays).name("timed-errors-fail").onError(IOException.class, errors::add).onError(_ -> {});
        var failed = windowed("timed-errors-failed", errors.getFirst().pipe(DeadLetter::value).interruptIf(i -> i == 3).orElse(() -> 100));
        var passed = windowed("timed-errors-passed", numbers);

        return new Part(Stream.concat(failed.nodes().stream(), passed.nodes().stream()).toList(), Stream.concat(failed.collected().stream(), passed.collected().stream()).toList());
    }

    /**
     * Error branches that depend on other nodes: one that never has a value, and one of the same item, which only has a value for
     * some of the items. The step runs for all the items regardless.
     */
    private static Part errorConditions(int items, int parallelism)
    {
        List<FlowOut<DeadLetter<Integer>>> errors = new ArrayList<>();
        var never = Flow.from(() -> 1).name("conditions-never").interrupt();
        var numbers = Flow.from(() -> range(items)).name("conditions-source").stream(IterableGenerator::new).setMaxParallelism(parallelism).name("conditions-gen");
        var known = numbers.interruptIf(i -> i % 2 == 0).name("conditions-known");
        var passed = numbers.pipe(i -> i == 2 ? i : failingInTwoWays(i)).name("conditions-fail")
            .onError(never, _ -> true, errors::add)
            .onError(known, i -> i > 0, errors::add)
            .onError(errors::add)
        ;
        return new Part(List.of(
            passed.or(errors.get(0).pipe(_ -> 1_000)).accumulate(List::copyOf).collect("conditions-passed"),
            errors.get(1).pipe(DeadLetter::value).accumulate(List::copyOf).collect("conditions-taken"),
            errors.get(2).pipe(DeadLetter::value).accumulate(List::copyOf).collect("conditions-left")
        ), List.of("conditions-passed", "conditions-taken", "conditions-left"));
    }

    /**
     * The same for items that are created from two streams, possibly before the values they wait for are available.
     */
    private static Part matchConditions(int items, int parallelism)
    {
        List<FlowOut<DeadLetter<Integer>>> errors = new ArrayList<>();
        var passed = timed("match-if-left", items, parallelism)
            .join(Window.within(Duration.ZERO, timed("match-if-right", items, parallelism)).on(i -> i, i -> i), (i, _) -> failingInTwoWays(i)).name("match-if")
            .onError(Flow.from(() -> 1).name("match-if-never").interrupt(), _ -> true, errors::add)
            .onError(Flow.from(() -> 1).name("match-if-known"), _ -> true, errors::add)
        ;
        return new Part(List.of(
            passed.or(errors.get(1).pipe(letter -> 100 * letter.value())).accumulate(Set::copyOf).collect("match-if-all"),
            errors.get(0).accumulate(Collection::size).collect("match-if-none")
        ), List.of("match-if-all", "match-if-none"));
    }

    private static int failingInTwoWays(int i) throws IOException
    {
        return switch (i % 3) {
            case 0 -> throw new IOException("unreachable");
            case 1 -> throw new IllegalStateException("closed");
            default -> i;
        };
    }

    private static FlowOut<Integer> withoutTheirValue(String name, int items, int parallelism)
    {
        var missing = Flow.from(() -> 1).name(name + "-value").interruptIf(_ -> true).name(name + "-value-cut");
        return Flow.stream(() -> new IterableGenerator<>(range(items))).setMaxParallelism(parallelism).name(name + "-gen")
            .interruptIf(i -> i == 2).name(name + "-cut")
            .timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO)).name(name + "-time")
            .join(missing, Integer::sum).name(name + "-join")
        ;
    }

    private static Part windowed(String name, FlowOut<Integer> values)
    {
        var all = values.accumulate(List::copyOf).name(name + "-all").collect(name + "-all");
        var windows = values.accumulate(Window.tumbling(Duration.ofSeconds(10)), (_, window) -> List.copyOf(window)).name(name + "-window")
            .accumulate(List::copyOf).name(name + "-windows")
            .collect(name + "-windows")
        ;

        return new Part(List.of(all, windows), List.of(name + "-all", name + "-windows"));
    }

    /**
     * Items that wait for a stream which stops before it gets to them: they are left to another run, not skipped.
     */
    private static Part abandonedFallbacks(int items)
    {
        var fallback = waitingInVain(left(items)).orElse(() -> { throw new AssertionError("it isn't skipped"); }).name("left-fallback").sink(_ -> { throw new AssertionError("it isn't there"); }).name("left-sink");

        return new Part(List.of(fallback), List.of());
    }

    /**
     * As {@link #abandonedFallbacks}, with a stream of their own whose last item waits along with them: what accumulates that stream
     * may have got the others by then, and never runs.
     */
    private static Part abandonedAccumulations(int items)
    {
        var left = left(items);
        var own = left.stream(_ -> new IterableGenerator<>(range(3))).name("left-own-gen");
        var late = own.interruptIf(i -> i < 3).name("left-own-last").join(waitingInVain(left), (i, _) -> i).name("left-own-late");
        var all = own.interruptIf(i -> i == 3).name("left-own-first").or(late).name("left-own");
        var size = all.accumulate(Collection::size).name("left-size").sink(_ -> { throw new AssertionError("it isn't whole"); }).name("left-size-sink");
        var one = folded(all).name("left-one-by-one").sink(_ -> { throw new AssertionError("it isn't whole"); }).name("left-one-by-one-sink");

        return new Part(List.of(size, one), List.of());
    }

    private static FlowOut<Integer> left(int items)
    {
        return Flow.from(() -> range(items)).name("left-source")
            .stream(IterableGenerator::new).name("left-gen")
            .timed(i -> Instant.ofEpochSecond(1 + i), Watermarks.bounded(Duration.ZERO)).name("left-time")
        ;
    }

    private static FlowOut<Integer> waitingInVain(FlowOut<Integer> left)
    {
        int[] next = { 0 };
        var other = Flow.<Integer>stream(() -> {
            next[0] = 0;
            return () -> next[0]++ == 0 ? Next.item(0) : Next.stop();
        }).name("stopping-gen").timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO)).name("stopping-time");

        return left.waitFor(Window.after(Duration.ofSeconds(1), other)).name("left-wait");
    }

    /**
     * A diamond whose source is interrupted: its join is blocked through both of its inputs.
     */
    private static Part diamond()
    {
        var top = Flow.from(() -> 1).name("top").interruptIf(_ -> true).name("top-cut");
        var diamond = top.pipe(i -> i + 1).name("left").join(top.pipe(i -> i * 2).name("right"), Integer::sum).name("diamond").collect("diamond");

        return new Part(List.of(diamond), List.of("diamond"));
    }

    /**
     * An empty stream whose accumulator feeds a join.
     */
    private static Part emptyJoin(int parallelism)
    {
        var count = Flow.from(() -> List.<Integer>of()).name("empty-source")
            .stream(IterableGenerator::new).setMaxParallelism(parallelism).name("empty-gen")
            .pipe(i -> i).name("empty-pipe")
            .accumulate(Collection::size).name("empty-count")
        ;
        var plus = count.join(Flow.from(() -> 5).name("five"), Integer::sum).name("empty-plus").collect("empty-plus");

        return new Part(List.of(plus), List.of("empty-plus"));
    }

    /**
     * A generator feeding an accumulator directly: each item has no slot, and closes as it opens.
     */
    private static Part direct(int items, int parallelism)
    {
        var direct = Flow.from(() -> range(items)).name("direct-source")
            .stream(IterableGenerator::new).setMaxParallelism(parallelism).name("direct-gen")
            .accumulate(List::copyOf).name("direct")
            .collect("direct")
        ;

        return new Part(List.of(direct), List.of("direct"));
    }

    /**
     * A stream whose items wait for another stream's accumulated value: each of its items waits for that whole stream.
     */
    private static Part waitingStream(int items, int parallelism)
    {
        var first = Flow.from(() -> range(items)).name("first-source")
            .stream(IterableGenerator::new).setMaxParallelism(parallelism).name("first-gen")
            .pipe(i -> i * 2).name("first-pipe")
        ;
        var firstSum = first.accumulate(SchedulerReplayTest::sum).name("first-sum").collect("first-sum");
        var second = Flow.from(() -> range(items)).name("second-source")
            .stream(IterableGenerator::new).setMaxParallelism(parallelism).name("second-gen")
            .waitFor(firstSum).name("second-wait")
            .pipe(i -> i + 1).name("second-pipe")
        ;
        var secondList = second.accumulate(List::copyOf).name("second-list").collect("second-list");

        return new Part(List.of(firstSum, secondList), List.of("first-sum", "second-list"));
    }

    /**
     * A stream joined to an interrupted single value: its items are blocked whole, at once when they open after it.
     */
    private static Part lostJoin(int items, int parallelism)
    {
        var lost = Flow.from(() -> 1).name("lost").interruptIf(_ -> true).name("lost-cut");
        var count = Flow.from(() -> range(items)).name("lost-source")
            .stream(IterableGenerator::new).setMaxParallelism(parallelism).name("lost-gen")
            .join(lost, Integer::sum).name("lost-join")
            .pipe(i -> i).name("lost-pipe")
            .accumulate(Collection::size).name("lost-count")
            .collect("lost-count")
        ;

        return new Part(List.of(count), List.of("lost-count"));
    }

    /**
     * Two accumulators on the same stream step: each receives every item.
     */
    private static Part twoAccumulators(int items, int parallelism)
    {
        var doubled = Flow.from(() -> range(items)).name("twice-source")
            .stream(IterableGenerator::new).setMaxParallelism(parallelism).name("twice-gen")
            .pipe(i -> i * 2).name("twice-pipe")
        ;
        var sum = doubled.accumulate(SchedulerReplayTest::sum).name("twice-sum").collect("twice-sum");
        var list = doubled.accumulate(List::copyOf).name("twice-list").collect("twice-list");

        return new Part(List.of(sum, list), List.of("twice-sum", "twice-list"));
    }

    /**
     * A stream step that fails on one item, a root step that fails, and one that throws an {@link Error}.
     */
    private static Part failures(int items, int parallelism)
    {
        var sum = Flow.from(() -> range(items)).name("failing-source")
            .stream(IterableGenerator::new).setMaxParallelism(parallelism).name("failing-gen")
            .pipe(i -> {
                if (i == 2)
                    throw new IllegalStateException("stream failure");
                return i;
            }).name("failing-pipe")
            .accumulate(SchedulerReplayTest::sum).name("failing-sum")
            .collect("failing-sum")
        ;
        var exception = Flow.from(() -> { throw new IllegalArgumentException("root failure"); }).name("exception").collect("exception");
        var error = Flow.from(() -> { throw new AssertionError("root error"); }).name("error").collect("error");

        return new Part(List.of(sum, exception, error), List.of());
    }

    /**
     * A stream started once per item of another. Its items join a value of their outer item, interrupted for one outer
     * item, and a root value; each outer item waits for its inner accumulation and pairs with it. A second inner stream
     * doesn't start for one outer item, its generator's input being interrupted.
     */
    private static Part nested(int outerItems, int innerItems, int parallelism)
    {
        List<List<Integer>> lists = new ArrayList<>();
        for (int i = 0; i < outerItems; i++)
        {
            int base = 10 * i;
            lists.add(IntStream.rangeClosed(1, innerItems).map(k -> base + k).boxed().toList());
        }
        var offset = Flow.from(() -> 100).name("offset");
        var outer = Flow.from(() -> lists).name("lists").stream(IterableGenerator::new).setMaxParallelism(parallelism).name("outer-gen");
        var first = outer.pipe(List::getFirst).name("first").interruptIf(f -> f == 11).name("first-cut");
        var perList = outer.stream(Skipping::new).setMaxParallelism(parallelism).name("inner-gen")
            .join(first, (i, f) -> i * f).name("scaled")
            .join(offset, Integer::sum).name("shifted")
            .accumulate(List::copyOf).name("per-list")
        ;
        var pairs = outer.waitFor(perList).name("outer-wait")
            .pipe(List::size).name("outer-size")
            .join(perList, List::of).name("pair")
            .accumulate(List::copyOf).name("pairs")
            .collect("pairs")
        ;
        var counts = outer.interruptIf(list -> list.getFirst() == 1).name("cut-list")
            .stream(IterableGenerator::new).setMaxParallelism(parallelism).name("cut-gen")
            .accumulate(Collection::size).name("cut-count")
            .accumulate(List::copyOf).name("cut-counts")
            .collect("cut-counts")
        ;

        return new Part(List.of(pairs, counts), List.of("pairs", "cut-counts"));
    }

    /**
     * Inner items that join a value of their outer item, interrupted for the second outer item, which blocks all of its
     * inner items: small enough to run in every order.
     */
    private static Part nestedJoin(int innerItems, int parallelism)
    {
        var outer = Flow.from(() -> List.of(range(innerItems), range(innerItems).stream().map(i -> i + 10).toList())).name("join-lists")
            .stream(IterableGenerator::new).setMaxParallelism(parallelism).name("join-outer")
        ;
        var first = outer.pipe(List::getFirst).name("join-first").interruptIf(f -> f == 11).name("join-cut");
        var all = outer.stream(IterableGenerator::new).setMaxParallelism(parallelism).name("join-inner")
            .join(first, (i, f) -> i * f).name("join-scaled")
            .accumulate(List::copyOf).name("join-per-list")
            .accumulate(List::copyOf).name("join-all")
            .collect("join-all")
        ;

        return new Part(List.of(all), List.of("join-all"));
    }

    /**
     * An inner stream that doesn't start for the first outer item, its generator's input being interrupted, and whose
     * outer item waits for its accumulation.
     */
    private static Part nestedWait(int parallelism)
    {
        var outer = Flow.from(() -> List.of(List.of(1), List.of(2, 3))).name("wait-lists")
            .stream(IterableGenerator::new).setMaxParallelism(parallelism).name("wait-outer")
        ;
        var count = outer.interruptIf(list -> list.size() == 1).name("wait-cut")
            .stream(IterableGenerator::new).setMaxParallelism(parallelism).name("wait-inner")
            .accumulate(Collection::size).name("wait-count")
        ;
        var all = outer.waitFor(count).name("wait-for-count")
            .join(count, (list, size) -> list.size() * 10 + size).name("wait-pair")
            .accumulate(List::copyOf).name("wait-all")
            .collect("wait-all")
        ;

        return new Part(List.of(all), List.of("wait-all"));
    }

    /**
     * Three levels, with an empty innermost stream and an interruption in the innermost items.
     */
    private static Part threeLevels(List<List<List<Integer>>> tree, int parallelism)
    {
        var all = Flow.from(() -> tree).name("tree")
            .stream(IterableGenerator::new).setMaxParallelism(parallelism).name("directories")
            .stream(IterableGenerator::new).setMaxParallelism(parallelism).name("files")
            .stream(IterableGenerator::new).setMaxParallelism(parallelism).name("lines")
            .interruptIf(i -> i == 2).name("line-cut")
            .accumulate(SchedulerReplayTest::sum).name("per-file")
            .accumulate(List::copyOf).name("per-directory")
            .accumulate(List::copyOf).name("tree-all")
            .collect("tree-all")
        ;

        return new Part(List.of(all), List.of("tree-all"));
    }

    /**
     * A step of a nested stream that fails on one of its items.
     */
    private static Part nestedFailures(int items, int parallelism)
    {
        var all = Flow.from(() -> List.of(range(items), range(items))).name("nested-failing-source")
            .stream(IterableGenerator::new).setMaxParallelism(parallelism).name("nested-failing-outer")
            .stream(IterableGenerator::new).setMaxParallelism(parallelism).name("nested-failing-inner")
            .pipe(i -> {
                if (i == items)
                    throw new IllegalStateException("nested failure");
                return i;
            }).name("nested-failing-pipe")
            .accumulate(SchedulerReplayTest::sum).name("nested-failing-sum")
            .accumulate(List::copyOf).name("nested-failing-all")
            .collect("nested-failing-all")
        ;

        return new Part(List.of(all), List.of());
    }

    /* Half of the seeds have items and streams that hold something to close */
    private static void replay(Case flow, int seed, String order)
    {
        var random = new Random(seed);
        new Replay(
            flow,
            random::nextInt,
            () -> random.nextBoolean() ? Integer.MAX_VALUE : random.nextInt(1, 4),
            order,
            InstantSource.system(),
            _ -> seed % 2 == 1 && random.nextBoolean()
        ).run();
    }

    private static List<Integer> range(int items)
    {
        return IntStream.rangeClosed(1, items).boxed().toList();
    }

    private static int sum(Collection<Integer> values)
    {
        return values.stream().mapToInt(Integer::intValue).sum();
    }

    /**
     * Every sequence of choices, one after the other: each run replays the recorded prefix, then takes the first choice
     * at each new point.
     */
    private static final class Exhaustive implements IntUnaryOperator
    {
        final List<Integer> choices = new ArrayList<>();
        private final List<Integer> widths = new ArrayList<>();
        private int position;

        @Override
        public int applyAsInt(int width)
        {
            if (this.position < this.choices.size())
            {
                Assertions.assertEquals(this.widths.get(this.position), width, "the same choices led to another state");
                return this.choices.get(this.position++);
            }
            this.choices.add(0);
            this.widths.add(width);
            this.position++;
            return 0;
        }

        /**
         * @return whether a sequence is left to run
         */
        boolean next()
        {
            this.position = 0;
            while (!this.choices.isEmpty() && this.choices.getLast() + 1 >= this.widths.getLast())
            {
                this.choices.removeLast();
                this.widths.removeLast();
            }
            if (this.choices.isEmpty())
                return false;
            this.choices.set(this.choices.size() - 1, this.choices.getLast() + 1);
            return true;
        }
    }

    /**
     * Some steps to replay as part of a flow, and the identifiers they collect.
     */
    private record Part(List<Node> nodes, List<String> collected) {}

    /**
     * What a run's outputs are compared to, on top of the invariants.
     */
    enum Oracle
    {
        /* What SerialLoop collects, whatever the order */
        SERIAL,
        /* What SerialLoop collects in the turns the run took: for streams that run one item at a time, each reading one latest value */
        TURNS,
        /* Nothing: no sequence of turns may do the same. Each value read, each accumulation and each closing is still checked */
        MODEL,
    }

    /**
     * A flow to replay, and what {@code SerialLoop} collects from it, or how it fails.
     */
    record Case(String name, CompiledFlow flow, OptionalInt maxConcurrency, List<String> collected, Oracle oracle, OutputMap expected, Optional<Throwable> failure, int batch)
    {
        Case(String name, CompiledFlow flow, OptionalInt maxConcurrency, List<String> collected, Oracle oracle, OutputMap expected, Optional<Throwable> failure)
        {
            this(name, flow, maxConcurrency, collected, oracle, expected, failure, 16);
        }

        static Case inTurns(String name, OptionalInt maxConcurrency, Part... parts) throws Exception
        {
            return of(name, maxConcurrency, parts).with(Oracle.TURNS);
        }

        static Case modelled(String name, OptionalInt maxConcurrency, Part... parts) throws Exception
        {
            return of(name, maxConcurrency, parts).with(Oracle.MODEL);
        }

        /**
         * A flow whose results the test checks itself. It runs once: nothing else runs its actors.
         */
        static Case checkedApart(OptionalInt maxConcurrency, Node... nodes)
        {
            return new Case("flow", Compiler.compile(List.of(nodes)), maxConcurrency, List.of(), Oracle.MODEL, new OutputMap(), Optional.empty());
        }

        private Case with(Oracle oracle)
        {
            return new Case(this.name, this.flow, this.maxConcurrency, this.collected, oracle, this.expected, this.failure, this.batch);
        }

        /**
         * @param batch how many items make it worth running an accumulator that takes them one by one
         */
        Case inBatchesOf(int batch)
        {
            return new Case(this.name, this.flow, this.maxConcurrency, this.collected, this.oracle, this.expected, this.failure, batch);
        }

        static Case of(String name, OptionalInt maxConcurrency, Part... parts) throws Exception
        {
            List<Node> nodes = new ArrayList<>();
            List<String> collected = new ArrayList<>();
            for (Part part : parts)
            {
                nodes.addAll(part.nodes());
                collected.addAll(part.collected());
            }

            var flow = Compiler.compile(nodes);
            var expected = new OutputMap();
            Optional<Throwable> failure = Optional.empty();
            try {
                expected = SerialRun.of(flow);
            }
            catch (StepFailure e) {
                failure = Optional.of(e.getCause());
            }
            /* The failures part's Error, which SerialLoop lets through as is */
            catch (AssertionError e) {
                failure = Optional.of(e);
            }
            return new Case(name, flow, maxConcurrency, collected, Oracle.SERIAL, expected, failure);
        }
    }

    /**
     * A flow that starts over, which writes instead of collecting, to replay once.
     */
    private record Restarted(Case flow, Runnable check)
    {
        void replay(IntUnaryOperator orders, String order)
        {
            var replay = new Replay(this.flow, orders, () -> Integer.MAX_VALUE, order);
            replay.run();
            try {
                Assertions.assertTrue(replay.restarts > 0, "nothing started over");
                this.check.run();
            }
            catch (AssertionError e) {
                throw new AssertionError(order + ":\n  " + String.join("\n  ", replay.log), e);
            }
        }
    }

    /**
     * A dispatched slot, executed when it was dispatched, with the event the loop hands back once it's chosen.
     */
    private record Flight(Slot slot, Optional<Outcome> outcome, Optional<Event> event)
    {
        boolean isClosing()
        {
            return this.event.filter(Event.Closed.class::isInstance).isPresent();
        }
    }

    /**
     * One run of a flow, as a loop drives it, checking the scheduler's invariants after every event.
     */
    static final class Replay
    {
        private final Case flow;
        private final IntUnaryOperator choose;
        private final IntSupplier capacity;
        private final String order;
        private final Scheduler scheduler;
        private final Heap heap = new Heap();
        private final Generators generators;
        /* The items whose callback ran */
        private final Set<Scope.Item> done = new HashSet<>();
        private final OutputMap output = new OutputMap();
        private final List<Flight> inFlight = new ArrayList<>();
        /* The items and streams whose closing was commanded, and hasn't come back */
        private final Set<Slot> closings = new HashSet<>();
        private final List<String> log = new ArrayList<>();
        private final Set<Slot> dispatched = new HashSet<>();
        /* Endings of the slots whose events were applied: the scheduler alone knows which slots it blocked */
        private final Map<Slot, Ending> applied = new HashMap<>();
        private final Map<Slot, Object> values = new HashMap<>();
        private final Map<Instance, Long> activations = new HashMap<>();
        private final Map<Instance, Long> items = new HashMap<>();
        private final Map<Instance, Set<Long>> openItems = new HashMap<>();
        private final Set<Instance> closedStreams = new HashSet<>();
        private final Map<NodeId, Integer> accumulators = new HashMap<>();
        private final Map<NodeId, List<NodeId>> members = new HashMap<>();
        /* For each generator, the generators of the streams each of its items starts */
        private final Map<NodeId, List<NodeId>> nested = new HashMap<>();
        /* The steps read through Latest, and, for each, how many turns SerialLoop needs to have the value read last */
        private final Set<NodeId> latest = new HashSet<>();
        private final Map<NodeId, Long> latestTurns = new HashMap<>();
        private final Map<NodeId, Integer> windows;
        /* The times of items as they are told, and the keys */
        private final Map<Scope.Item, Instant> times = new HashMap<>();
        private final Map<Slot, Optional<Object>> keys = new HashMap<>();
        /* Those of the items that have one, until they close */
        private final Map<Scope.Item, Object> lanes = new HashMap<>();
        /* How many values the heap held at most */
        int mostHeld;
        /* Streams whose generator is done, and those a signal ended */
        private final Set<NodeId> exhausted = new HashSet<>();
        private final Set<NodeId> stopped = new HashSet<>();
        /* The turns this run amounts to: signals apart, since an item generated before one may run after it */
        private final List<NodeId> turns = new ArrayList<>();
        private final List<NodeId> signals = new ArrayList<>();
        /* What accumulators that take items one by one have added up, and how many items they were given. How many batches came
           before the last ones */
        private final Map<Slot, Outcome.Folded> folded = new HashMap<>();
        private final Map<Slot, Long> given = new HashMap<>();
        int batches;
        private boolean failed;
        private int restarts;
        /* The number of events after which the run is asked to end, if any, and the parts of the flow in which something was dispatched */
        int endsAfter = -1;
        private int events;
        private boolean isEnding;
        private final Map<NodeId, NodeId> parts;
        final Set<NodeId> startedParts = new HashSet<>();

        Replay(Case flow, IntUnaryOperator choose, IntSupplier capacity, String order)
        {
            this(flow, choose, capacity, order, InstantSource.system(), _ -> false);
        }

        /**
         * @param holds which items and streams hold something to close, that comes back as any slot in flight
         */
        Replay(Case flow, IntUnaryOperator choose, IntSupplier capacity, String order, InstantSource clock, Predicate<Slot> holds)
        {
            this.flow = flow;
            this.choose = choose;
            this.capacity = capacity;
            this.order = order;
            this.generators = new Generators(flow.flow().followers(), Restarts.of(flow.flow()));
            this.scheduler = new Scheduler(flow.flow(), clock, holds, Watch.NONE, flow.batch());
            this.windows = flow.flow().windows();
            this.parts = flow.flow().parts();
            for (Step step : flow.flow().steps().values())
            {
                if (step instanceof Step.Accumulate(_, _, var input))
                    this.accumulators.merge(input, 1, Integer::sum);
                if (step instanceof Step.CombineSoFar(_, _, _, var read))
                    this.latest.add(read);
            }
            Unit.segments(flow.flow().order()).forEach(segment -> {
                this.members.put(segment.generator(), segment.steps());
                this.nested.put(segment.generator(), segment.units().stream()
                    .filter(unit -> unit instanceof Unit.Segment)
                    .map(unit -> ((Unit.Segment) unit).generator())
                    .toList()
                );
            });
        }

        void run()
        {
            try {
                this.handle(this.scheduler.start());
                this.endIfTold();
                this.dispatch();
                /* As the loop, which tells the scheduler nothing more once a step failed */
                while (!this.failed && this.scheduler.status() == Scheduler.Status.RUNNING)
                {
                    this.deliver(this.inFlight.remove(this.choose.applyAsInt(this.inFlight.size())));
                    this.endIfTold();
                    this.dispatch();
                }
                this.checkEnd();
            }
            catch (Throwable e) {
                throw new AssertionError(this.flow.name() + " " + this.flow.maxConcurrency() + ", " + this.order + ":\n  " + String.join("\n  ", this.log), e);
            }
        }

        private void endIfTold() throws StepFailure
        {
            if (this.events++ != this.endsAfter)
                return;
            this.isEnding = true;
            this.log.add("end");
            this.handle(this.scheduler.end());
        }

        int partsLeftOut()
        {
            return Set.copyOf(this.parts.values()).size() - this.startedParts.size();
        }

        private void dispatch()
        {
            if (this.failed)
                return;
            for (Command.Dispatch dispatch : this.scheduler.poll(Math.min(this.capacity.getAsInt(), this.flow.maxConcurrency().orElse(Integer.MAX_VALUE) - this.inFlight.size())))
            {
                this.log.add("dispatch " + dispatch);
                boolean isNew = this.startedParts.add(this.parts.get(dispatch.slot().step()));
                Assertions.assertFalse(this.isEnding && isNew, () -> dispatch.slot() + " starts a part of the flow once the run has to end");
                this.checkDispatch(dispatch);
                this.inFlight.add(this.execute(dispatch));
            }

            /* Invariants 4, 6 and 8 */
            var status = this.scheduler.status();
            /* The loop queues closings, so more may be commanded than the cap */
            Assertions.assertTrue(this.inFlight.stream().filter(f -> !f.isClosing()).count() <= this.flow.maxConcurrency().orElse(Integer.MAX_VALUE), "too many slots in flight");
            Assertions.assertNotEquals(Scheduler.Status.STALLED, status, () -> this.scheduler.stall().orElse(""));
            Assertions.assertEquals(!this.inFlight.isEmpty(), status == Scheduler.Status.RUNNING, "in flight: " + this.inFlight.size() + ", " + status);
            for (var stream : this.openItems.entrySet())
            {
                long activation = this.inFlight.stream().filter(f -> !f.isClosing() && this.isActivation(f.slot()) && Instance.of(f.slot()).equals(stream.getKey())).count();
                long open = stream.getValue().stream().filter(index -> this.isAtWork(stream.getKey(), index)).count();
                Assertions.assertTrue(open + activation <= this.maxParallelism(stream.getKey().generator()), "too many items of " + stream.getKey() + " open");
            }
        }

        /**
         * @return whether an open item counts: it doesn't while it only waits for another stream, or for its turn
         */
        private boolean isAtWork(Instance stream, long index)
        {
            var lane = this.lanes.get(stream.item(index));
            if (this.waits(stream.generator()))
                return lane == null ? this.isRunning(stream, index) : this.isRunning(stream, index, slot -> !this.tellsTime(slot.step()));
            return lane == null || this.openItems.get(stream).stream().noneMatch(before -> before < index && lane.equals(this.lanes.get(stream.item(before))));
        }

        /**
         * Of the items with the same lane, none other runs, and those before are over, unless they wait for another stream.
         */
        private void assertTurn(Slot slot, Scope.Item item)
        {
            var lane = this.lanes.get(item);
            if (lane == null || this.tellsTime(slot.step()))
                return;
            var stream = Instance.of(item);
            this.lanes.forEach((other, otherLane) -> {
                if (other.equals(item) || !otherLane.equals(lane) || !Instance.of(other).equals(stream))
                    return;
                Assertions.assertFalse(this.isRunning(stream, other.index(), running -> !this.tellsTime(running.step())), () -> slot + " dispatched while " + other + " runs, in the same lane");
                Assertions.assertTrue(other.index() > item.index() || this.waits(stream.generator()), () -> slot + " dispatched before " + other + " closed, in the same lane");
            });
        }

        /**
         * @return whether the time of an item depends on the step
         */
        private boolean tellsTime(NodeId step)
        {
            return this.flow.flow().times().values().stream().anyMatch(time -> this.needs(time, step));
        }

        private boolean needs(NodeId step, NodeId needed)
        {
            return step.equals(needed) || this.flow.flow().requirements().get(step).stream().anyMatch(requirement -> this.needs(requirement.step(), needed));
        }

        private boolean waits(NodeId generator)
        {
            return this.members.get(generator).stream()
                .flatMap(step -> this.flow.flow().requirements().get(step).stream())
                .anyMatch(requirement -> requirement instanceof Requirement.Passed)
            ;
        }

        private boolean isRunning(Instance stream, long index)
        {
            return this.isRunning(stream, index, _ -> true);
        }

        private boolean isRunning(Instance stream, long index, Predicate<Slot> isCounted)
        {
            var item = stream.item(index);
            /* An item may rest while something is closed in a stream that it started */
            return this.inFlight.stream().filter(flight -> isCounted.test(flight.slot()) && (!flight.isClosing() || flight.slot().equals(Slot.of(item)))).anyMatch(flight -> {
                for (Scope scope = flight.slot().scope(); scope instanceof Scope.Item(var parent, _, _); scope = parent)
                {
                    if (scope.equals(item))
                        return true;
                }
                return false;
            });
        }

        /**
         * Every item of the other stream up to that time went through the step, or never will. What is late isn't waited for.
         */
        private void assertPassed(Slot slot, Requirement.Passed requirement)
        {
            var until = EventTime.plus(this.times.get((Scope.Item) slot.scope()), requirement.distance());
            this.times.forEach((item, time) -> {
                if (!item.generator().equals(requirement.generator()) || time.isAfter(until) || this.isLate(item) || !this.openItems.get(Instance.of(item)).contains(item.index()))
                    return;
                var required = new Slot(requirement.step(), item);
                Assertions.assertTrue(this.applied.containsKey(required) || this.scheduler.ending(required).isPresent(), () -> slot + " dispatched before " + required + " ended");
            });
        }

        private boolean isLate(Scope.Item item)
        {
            var step = this.flow.flow().times().get(item.generator());
            if (step == null)
                return false;
            var lateness = ((Step.ItemTime) this.flow.flow().steps().get(step)).watermarks().lateness();
            return this.times.entrySet().stream().anyMatch(other ->
                other.getKey().generator().equals(item.generator()) && other.getKey().index() < item.index() && EventTime.minus(other.getValue(), lateness).isAfter(this.times.get(item))
            );
        }

        /**
         * Invariants 1, 2, 3, 5 and 8, for a slot as it's handed out.
         */
        private void checkDispatch(Command.Dispatch dispatch)
        {
            Slot slot = dispatch.slot();
            Assertions.assertEquals(Optional.empty(), this.scheduler.ending(slot), "dispatched after it ended");
            if (dispatch.reads() instanceof Command.Reads.Batch batch)
            {
                this.checkBatch(slot, batch);
                if (!batch.isLast())
                    return;
            }
            Assertions.assertTrue(this.dispatched.add(slot), "dispatched twice");

            Scope waitsIn = this.isActivation(slot) ? ((Scope.Item) slot.scope()).parent() : slot.scope();
            for (Requirement requirement : this.requirements(slot))
            {
                switch (requirement) {
                    case Requirement.SameScope(var step) -> this.assertMet(slot, new Slot(step, waitsIn));
                    case Requirement.Enclosing(var step, var level) -> this.assertMet(slot, new Slot(step, waitsIn.ancestor(level)));
                    case Requirement.StreamClosed(_, var generator) -> Assertions.assertTrue(this.closedStreams.contains(this.instance(generator, waitsIn)), "dispatched before " + generator + " closed");
                    /* Once the other stream is idle, a wait is over, whatever comes before the step runs */
                    case Requirement.Passed passed when !this.mayBeIdle() -> this.assertPassed(slot, passed);
                    case Requirement.Passed _ -> {}
                    /* The item is there because of it */
                    case Requirement.Matched _, Requirement.WindowClosed _ -> {}
                }
            }

            for (Scope scope = waitsIn; scope instanceof Scope.Item item; scope = item.parent())
                this.assertTurn(slot, item);

            if (this.isActivation(slot))
            {
                Assertions.assertEquals(this.items.getOrDefault(Instance.of(slot), 0L), ((Scope.Item) slot.scope()).index(), "items numbered with a gap");
                Assertions.assertTrue(this.inFlight.stream().noneMatch(f -> !f.isClosing() && this.isActivation(f.slot()) && Instance.of(f.slot()).equals(Instance.of(slot))), "two activations at once");
                Assertions.assertFalse(this.stopped.contains(slot.step()), "generates after the signal that ends it");
                Assertions.assertFalse(this.servesNobody(slot.step()), "generates after the streams it serves closed");
            }
            if (dispatch.reads() instanceof Command.Reads.Items && this.flow.flow().steps().get(slot.step()) instanceof Step.Accumulate(_, _, var input))
                Assertions.assertEquals(this.items.getOrDefault(this.instance(this.flow.flow().generatorOf(input).orElseThrow(), slot.scope()), 0L), ((Command.Reads.Items) dispatch.reads()).count());
        }

        /**
         * An accumulator gets each item once, in order, once it is over, and one batch at a time.
         */
        private void checkBatch(Slot slot, Command.Reads.Batch batch)
        {
            var stream = this.streamOf(slot);
            Assertions.assertEquals(this.given.getOrDefault(slot, 0L), batch.from(), "items lost, or given twice");
            Assertions.assertTrue(this.inFlight.stream().noneMatch(flight -> flight.slot().equals(slot)), "two batches at once");
            for (long index = batch.from(); index < batch.to(); index++)
                Assertions.assertFalse(this.openItems.get(stream).contains(index), "item " + index + " is given before it's over");
            if (batch.isLast())
                Assertions.assertEquals(this.items.getOrDefault(stream, 0L), batch.to(), "items left out");
            else {
                Assertions.assertTrue(batch.to() - batch.from() >= this.flow.batch(), "too small a batch");
                Assertions.assertFalse(this.closedStreams.contains(stream), "a batch after the stream closed");
                for (var item = slot.scope(); item instanceof Scope.Item inner; item = inner.parent())
                    this.assertTurn(slot, inner);
                this.batches++;
            }
            this.given.put(slot, batch.to());
        }

        /**
         * @return the stream whose items an accumulator takes
         */
        private Instance streamOf(Slot accumulator)
        {
            return this.instance(this.flow.flow().generatorOf(this.flow.flow().steps().get(accumulator.step()).inputs().getFirst()).orElseThrow(), accumulator.scope());
        }

        /**
         * @return the instance of the generator's stream that runs within {@code scope} or a scope enclosing it
         */
        private Instance instance(NodeId generator, Scope scope)
        {
            return new Instance(generator, scope.ancestor(this.flow.flow().enclosingOf(generator)));
        }

        private void assertMet(Slot slot, Slot required)
        {
            var ending = Optional.ofNullable(this.applied.get(required)).or(() -> this.scheduler.ending(required));
            Assertions.assertTrue(ending.isPresent(), "dispatched before " + required + " ended");
            if (this.flow.flow().goesOnWithout(slot.step(), required.step()))
                Assertions.assertNotEquals(Ending.ABANDONED, ending.get(), "dispatched although " + required + " is left to another run");
            else
                Assertions.assertEquals(Ending.COMPLETED, ending.get(), "dispatched before " + required + " completed");
        }

        /**
         * @return whether a stream has no life of its own, and those that use it closed, or are in the same case. With windows,
         *         that isn't enough to end it, as they may keep items of closed streams for it, nor needed, as the items of a
         *         stopped stream may wait for it
         */
        private boolean isOver(Instance stream)
        {
            return this.closedStreams.contains(stream) || this.closings.contains(new Slot(stream.generator(), stream.parent()));
        }

        private boolean servesNobody(NodeId generator)
        {
            return this.flow.flow().times().isEmpty() && this.isUseless(generator, new HashSet<>());
        }

        private boolean isUseless(NodeId generator, Set<NodeId> seen)
        {
            var users = this.flow.flow().users().getOrDefault(generator, List.of());
            return !users.isEmpty() && users.stream().allMatch(user -> !seen.add(user) || this.isOver(new Instance(user, Scope.ROOT)) || this.isUseless(user, seen));
        }

        /**
         * Reads a latest value as the loop does, and checks that it's the one of the highest item whose step completed.
         */
        private Optional<Object> readLatest(NodeId step, NodeId reader)
        {
            var read = this.heap.latest(step);
            var expected = this.values.entrySet().stream()
                .filter(entry -> entry.getKey().step().equals(step))
                .max(Comparator.comparing(entry -> ((Scope.Item) entry.getKey().scope()).index()))
                .map(Map.Entry::getValue)
            ;
            Assertions.assertEquals(expected, read, reader + " reads another value than the latest of " + step);
            return read;
        }

        /**
         * Translates what just happened to turns of {@code SerialLoop}: a stream that reads a latest value takes its turn
         * as it reads it, one that is read as its value completes, and one that ends another as its signal does.
         */
        private void turn(Slot slot, boolean dispatch)
        {
            if (this.flow.oracle() != Oracle.TURNS)
                return;

            var step = this.flow.flow().steps().get(slot.step());
            NodeId stream = ((Scope.Item) slot.scope()).generator();
            boolean reads = this.members.get(stream).stream().anyMatch(member -> this.flow.flow().steps().get(member) instanceof Step.CombineSoFar);
            if (dispatch)
            {
                if (step instanceof Step.CombineSoFar)
                    this.turns.add(stream);
            }
            else if (this.flow.flow().stops().containsKey(slot.step()))
                this.signals.add(stream);
            else if (this.latest.contains(slot.step()))
            {
                /* Turns go in generation order: a later item's value takes those of the items before it too */
                long before = this.latestTurns.getOrDefault(slot.step(), 0L);
                long after = Math.max(before, ((Scope.Item) slot.scope()).index() + 1);
                for (long i = before; i < after; i++)
                    this.turns.add(stream);
                this.latestTurns.put(slot.step(), after);
            }
            else if (this.isActivation(slot) && !reads && !this.flow.flow().users().containsKey(stream))
                this.turns.add(stream);
        }

        /**
         * What {@code SerialLoop} collects when it takes the turns of this run, then goes on as it does by default.
         */
        private OutputMap followed() throws Exception
        {
            var script = new ArrayDeque<>(this.turns);
            script.addAll(this.signals);
            int[] declined = { 0 };
            return SerialRun.of(this.flow.flow(), Heap::new, Optional.of(generator -> {
                if (script.isEmpty())
                    return true;
                if (!script.peek().equals(generator))
                {
                    Assertions.assertTrue(++declined[0] < 100, () -> "SerialLoop can't follow the turns " + script);
                    return false;
                }
                declined[0] = 0;
                script.poll();
                return true;
            }), InstantSource.system());
        }

        /**
         * What the loop does on dispatch: read the inputs from the heap, then run the step, here and now.
         */
        private Flight execute(Command.Dispatch dispatch)
        {
            Slot slot = dispatch.slot();
            Step step = this.flow.flow().steps().get(slot.step());
            try {
                Outcome outcome;
                if (slot.scope() instanceof Scope.Item item && this.isActivation(slot))
                {
                    var generator = this.generators.get(Generators.streamOf(item));
                    List<Object> inputs = generator.isPresent() ? List.of() : this.consume(step, item.parent());
                    outcome = StepExecution.execute(step, slot, inputs, Input.empty(), generator);
                }
                else if (dispatch.reads() instanceof Command.Reads.Items(var items))
                    outcome = StepExecution.execute(step, slot, List.of(this.accumulated(step, slot, 0, items)), Input.empty(), Optional.empty());
                else if (dispatch.reads() instanceof Command.Reads.Batch(var from, var to, var isLast))
                {
                    outcome = Watch.NONE.fold(step, slot, Optional.ofNullable(this.folded.remove(slot)), this.accumulated(step, slot, from, to), OptionalLong.empty(), () -> false);
                    if (isLast && outcome instanceof Outcome.Folded(_, var state))
                        outcome = new Outcome.Completed(slot, state);
                }
                else if (step instanceof Step.CombineSoFar(_, _, _, var read))
                {
                    var inputs = this.consume(step, slot.scope());
                    inputs.add(this.readLatest(read, slot.step()));
                    this.turn(slot, true);
                    outcome = this.execute(step, slot, inputs);
                }
                else if (dispatch.reads() instanceof Command.Reads.Kept(var read, var taken))
                {
                    /* Some of what a late item would read may be gone. What comes back from an idle stream may be late itself,
                       and an item doesn't wait for it: an earlier value is fine then, or none */
                    var readable = this.readable((Step.CombineWithin) step, (Scope.Item) slot.scope());
                    if (this.mayBeIdle())
                        Assertions.assertTrue(readable.containsAll(read), () -> read + " read, and not only some of " + readable);
                    else if (!this.isLate((Scope.Item) slot.scope()))
                        Assertions.assertEquals(taken == Step.Taken.ALL ? readable : readable.subList(Math.max(0, readable.size() - 1), readable.size()), read);
                    read.forEach(value -> this.generators.read((Scope.Item) slot.scope(), (Scope.Item) value.scope()));
                    var inputs = this.consume(step, slot.scope());
                    inputs.add(taken.of(read.stream().map(this.heap::held).toList()));
                    outcome = this.execute(step, slot, inputs);
                }
                else if (dispatch.reads() instanceof Command.Reads.Pair(var left, var right))
                {
                    this.open((Scope.Item) slot.scope());
                    outcome = this.execute(step, slot, Arrays.asList(this.readOnce(left), this.readOnce(right)));
                }
                else if (dispatch.reads() instanceof Command.Reads.Window(var start, var values))
                {
                    this.open((Scope.Item) slot.scope());
                    outcome = this.execute(step, slot, List.of(start, values.stream().map(this::readOnce).toList()));
                }
                else
                    outcome = this.execute(step, slot, this.consume(step, slot.scope()));

                return new Flight(slot, Optional.of(outcome), Event.of(outcome, step));
            }
            /* An actor's Error escapes execute: the loop learns that its dispatch threw, which ends the run */
            catch (AssertionError e) {
                if (!"root error".equals(e.getMessage()))
                    throw e;
                return new Flight(slot, Optional.empty(), Optional.empty());
            }
        }

        /**
         * Runs a step like a worker does, including the handling of its failures, with the values that its conditions need.
         */
        private Outcome execute(Step step, Slot slot, List<Object> inputs)
        {
            var onError = Optional.ofNullable(this.flow.flow().onErrors().get(step.id())).map(any -> any.given(this.heap.consumePresent(any.others(), slot.scope())));
            return StepExecution.absorb(StepExecution.execute(step, slot, inputs, Input.empty(), Optional.empty()), step, inputs, onError, () -> false);
        }

        /**
         * Invariant 5: an accumulator receives exactly the items whose branch completed, in generation order.
         */
        private List<Object> accumulated(Step step, Slot slot, long from, long to)
        {
            NodeId input = step.inputs().getFirst();
            NodeId generator = this.flow.flow().generatorOf(input).orElseThrow();
            var received = this.heap.consumeAll(input, generator, slot.scope(), from, to);
            List<Object> expected = new ArrayList<>();
            for (long k = from; k < to; k++)
            {
                var item = new Slot(input, new Scope.Item(slot.scope(), generator, k));
                if (this.values.containsKey(item))
                    expected.add(this.values.get(item));
            }
            Assertions.assertEquals(expected, received, "accumulator " + slot.step() + " received other items");
            return received;
        }

        private void open(Scope.Item item)
        {
            Assertions.assertTrue(this.openItems.computeIfAbsent(Instance.of(item), _ -> new HashSet<>()).add(item.index()), "item " + item + " opened twice");
        }

        private Object readOnce(Slot slot)
        {
            Object value = this.heap.held(slot);
            this.heap.letGo(slot);
            Assertions.assertEquals(this.values.get(slot), value);
            return value;
        }

        private boolean mayBeIdle()
        {
            return this.flow.flow().times().values().stream().anyMatch(step -> ((Step.ItemTime) this.flow.flow().steps().get(step)).watermarks().idleAfter().isPresent());
        }

        /**
         * @return the slots of the values an item may read, in order: of those with its key that aren't late, the ones in its
         *         window. It has to read them all, or the last one
         */
        private List<Slot> readable(Step.CombineWithin step, Scope.Item reader)
        {
            var key = this.keys.get(new Slot(step.input().key(), reader));
            return this.keys.entrySet().stream()
                .filter(told -> told.getKey().step().equals(step.read().key()) && told.getValue().equals(key))
                .map(told -> (Scope.Item) told.getKey().scope())
                .filter(item -> !this.isLate(item) && !this.times.get(item).isAfter(this.times.get(reader).plus(step.span().after())))
                .filter(item -> !this.times.get(item).isBefore(EventTime.minus(this.times.get(reader), step.span().before())))
                .sorted(Comparator.<Scope.Item, Instant>comparing(this.times::get).thenComparing(Scope.Item::index))
                .map(item -> new Slot(step.read().value(), item))
                .toList()
            ;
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
         * What the loop does with an outcome: record its value, then apply its event.
         */
        private void deliver(Flight flight) throws StepFailure
        {
            switch (flight.outcome().orElse(null)) {
                case Outcome.Completed(var slot, var value) -> {
                    if (this.flow.flow().steps().get(slot.step()) instanceof Step.Collect(_, var identifier, _))
                        this.output.set(identifier, value);
                    this.keep(slot, value);
                }
                case Outcome.Generated(var slot, var generator, var next, _) -> {
                    var scope = (Scope.Item) slot.scope();
                    this.generators.created(Generators.streamOf(scope), generator);
                    if (next instanceof Next.Item<?>(var value, var onDone))
                    {
                        this.generators.generated(scope, () -> {
                            Assertions.assertTrue(this.done.add(scope), "item " + scope + " is done twice");
                            onDone.ifPresent(Runnable::run);
                        });
                        this.keep(slot, value);
                    }
                }
                case Outcome.Timed(var slot, var value, _) -> this.keep(slot, value);
                case Outcome.Caught caught -> this.keep(caught.branch(), caught.letter());
                case Outcome.Folded some -> this.folded.put(some.slot(), some);
                case null, default -> {}
            }

            this.log.add("event " + flight.event());
            /* It failed, which ends the run */
            if (flight.event().isEmpty())
            {
                this.failed = true;
                return;
            }
            var event = flight.event().get();
            this.track(event);
            var commands = this.scheduler.apply(event);
            this.log.add("  -> " + commands);
            this.handle(commands);
            this.mostHeld = Math.max(this.mostHeld, this.heap.size());
            /* Nothing else lets go of an item, apart from windows, whose tests check it */
            if (this.flow.flow().times().isEmpty() && (!commands.isEmpty() || !this.latest.isEmpty()))
                this.checkDone(false);
        }

        /**
         * Exactly the items that are done had their callback run.
         *
         * @param ended whether the run is done
         */
        private void checkDone(boolean ended)
        {
            this.items.forEach((stream, count) -> {
                for (long i = 0; i < count; i++)
                {
                    var item = new Scope.Item(stream.parent(), stream.generator(), i);
                    Assertions.assertEquals(this.isDone(item, ended), this.done.contains(item), "whether " + item + " is done");
                }
            });
        }

        private boolean isDone(Scope.Item item, boolean ended)
        {
            if (this.openItems.get(new Instance(item.generator(), item.parent())).contains(item.index()))
                return false;
            for (NodeId step : this.latest)
            {
                /* The latest value is the one of the highest item */
                if (this.values.containsKey(new Slot(step, item)) && this.values.keySet().stream().noneMatch(slot -> slot.step().equals(step) && ((Scope.Item) slot.scope()).index() > item.index()))
                    return false;
            }
            if (this.accumulators.keySet().stream().noneMatch(step -> this.values.containsKey(new Slot(step, item))))
                return true;
            return switch (item.parent()) {
                case Scope.Root _ -> ended;
                case Scope.Item parent -> this.isDone(parent, ended);
            };
        }

        private void keep(Slot slot, Object value) throws StepFailure
        {
            int consumers = this.flow.flow().consumersOf(slot.step()) + this.windows.getOrDefault(slot.step(), 0);
            if (this.latest.contains(slot.step()))
            {
                this.generators.keep((Scope.Item) slot.scope());
                var outdated = this.heap.pushLatest(slot, value, consumers);
                if (outdated.isPresent())
                    this.generators.letGo((Scope.Item) outdated.get().scope());
            }
            else
                this.heap.push(slot, value, consumers);
            this.values.put(slot, value);
        }

        private void track(Event event)
        {
            /* An interrupted item leaves no value to read: it takes no turn until a later one completes */
            if (event instanceof Event.Ended(var slot, var ending) && slot.scope() instanceof Scope.Item && (ending == Ending.COMPLETED || !this.latest.contains(slot.step())))
                this.turn(slot, false);
            if (event instanceof Event.Activated(var slot, var next, _) && next == Event.Yield.ITEM)
                this.turn(slot, false);

            switch (event) {
                case Event.Ended(var slot, var ending) -> {
                    Assertions.assertNull(this.applied.put(slot, ending));
                    if (ending == Ending.COMPLETED && this.flow.flow().stops().containsKey(slot.step()))
                        this.stopped.add(this.flow.flow().stops().get(slot.step()));
                    if (this.isActivation(slot))
                        this.exhausted.add(slot.step());
                }
                case Event.Caught(var slot, var start) -> {
                    Assertions.assertNull(this.applied.put(slot, Ending.INTERRUPTED));
                    Assertions.assertNull(this.applied.put(new Slot(start, slot.scope()), Ending.COMPLETED));
                }
                case Event.Timed(var slot, var time) -> {
                    Assertions.assertNull(this.applied.put(slot, Ending.COMPLETED));
                    this.times.put((Scope.Item) slot.scope(), time);
                }
                case Event.Keyed(var slot, var key) -> {
                    Assertions.assertNull(this.applied.put(slot, Ending.COMPLETED));
                    this.keys.put(slot, Optional.ofNullable(key));
                }
                case Event.Activated(var slot, var next, var lane) -> {
                    lane.ifPresent(known -> this.lanes.put((Scope.Item) slot.scope(), known));
                    this.activations.merge(Instance.of(slot), 1L, Long::sum);
                    switch (next) {
                        /* The next activation is the same slot again */
                        case SKIP, RESTART -> this.dispatched.remove(slot);
                        case END, STOP -> {
                            Assertions.assertNull(this.applied.put(slot, Ending.COMPLETED));
                            this.exhausted.add(slot.step());
                        }
                        case ITEM -> {
                            Assertions.assertNull(this.applied.put(slot, Ending.COMPLETED));
                            this.items.merge(Instance.of(slot), 1L, Long::sum);
                            Assertions.assertTrue(this.openItems.computeIfAbsent(Instance.of(slot), _ -> new HashSet<>()).add(((Scope.Item) slot.scope()).index()));
                        }
                    }
                }
                case Event.Closed(var slot) -> this.closings.remove(slot);
                case Event.Folded _ -> {}
            }
        }

        /**
         * What the loop does with the scheduler's commands: drop the values of a closed item, except those its stream's
         * accumulators read.
         */
        private void handle(List<Command> commands) throws StepFailure
        {
            for (Command command : commands)
            {
                switch (command) {
                    case Command.Close(var slot) -> {
                        Assertions.assertTrue(this.closings.add(slot), "what " + slot + " holds is closed twice");
                        this.inFlight.add(new Flight(slot, Optional.empty(), Optional.of(new Event.Closed(slot))));
                    }
                    case Command.Restarted(var streams, var ended) -> this.restart(streams, ended);
                    case Command.ItemClosed(var item) -> {
                        Assertions.assertFalse(this.closings.contains(Slot.of(item)), "item " + item + " closed before what it holds");
                        Assertions.assertTrue(this.openItems.get(new Instance(item.generator(), item.parent())).remove(item.index()), "item " + item + " closed twice, or never opened");
                        this.lanes.remove(item);
                        /* An item outlives the streams it started */
                        for (NodeId generator : this.nested.get(item.generator()))
                            Assertions.assertTrue(this.closedStreams.contains(new Instance(generator, item)), "item " + item + " closed before its stream " + generator);
                        boolean accumulated = this.retain(new Slot(item.generator(), item));
                        for (NodeId step : this.members.get(item.generator()))
                            accumulated |= this.retain(new Slot(step, item));
                        this.generators.itemClosed(item, accumulated);
                    }
                    case Command.StreamClosed(var generator, var parent) -> {
                        var instance = new Instance(generator, parent);
                        Assertions.assertFalse(this.closings.contains(new Slot(generator, parent)), "stream " + instance + " closed before what it holds");
                        Assertions.assertTrue(this.closedStreams.add(instance), "stream " + instance + " closed twice");
                        Assertions.assertTrue(this.openItems.getOrDefault(instance, Set.of()).isEmpty(), "stream " + instance + " closed with open items");
                        Assertions.assertTrue(
                            !this.flow.flow().times().isEmpty() && this.flow.flow().users().containsKey(generator) || this.exhausted.contains(generator) || this.stopped.contains(generator) || this.servesNobody(generator) || !this.activations.containsKey(instance),
                            "stream " + instance + " closed, and nothing ended it"
                        );
                    }
                    case Command.ItemDerived(var item, var sources) -> {
                        long index = this.items.merge(Instance.of(item), 1L, Long::sum) - 1;
                        Assertions.assertEquals(index, item.index(), "items numbered with a gap");
                        this.times.put(item, switch (this.flow.flow().steps().get(item.generator())) {
                            case Step.AccumulateWindow window -> EventTime.plus(EventTime.windowStart(this.times.get((Scope.Item) sources.getFirst().scope()), window.size()), window.size());
                            default -> EventTime.max(this.times.get((Scope.Item) sources.getFirst().scope()), this.times.get((Scope.Item) sources.getLast().scope()));
                        });
                        if (this.flow.flow().steps().get(item.generator()) instanceof Step.Match && this.lanes.get((Scope.Item) sources.getFirst().scope()) instanceof Object lane)
                            this.lanes.put(item, lane);
                        sources.forEach(this.heap::share);
                        this.generators.derived(item, sources.stream().map(source -> (Scope.Item) source.scope()).toList());
                    }
                    case Command.ItemAbandoned(var item) -> this.generators.keep(item);
                    case Command.AccumulatorAbandoned(var slot, var reads) -> {
                        var step = this.flow.flow().steps().get(slot.step());
                        switch (reads) {
                            case Command.Reads.Items(var count) -> this.accumulated(step, slot, 0, count);
                            case Command.Reads.Batch(var from, var to, _) -> this.accumulated(step, slot, from, to);
                            default -> Assertions.fail(slot + " would have read " + reads);
                        }
                        this.folded.remove(slot);
                    }
                    case Command.ValueHeld(var value, var windows) -> {
                        for (int i = 0; i < windows; i++)
                        {
                            this.heap.hold(value);
                            this.generators.keep((Scope.Item) value.scope());
                        }
                    }
                    case Command.ValueReleased(var value, var isDone) -> {
                        this.heap.letGo(value);
                        if (isDone)
                            this.generators.letGo((Scope.Item) value.scope());
                    }
                }
            }
        }

        private void restart(Set<Slot> streams, Set<NodeId> ended) throws StepFailure
        {
            this.restarts++;
            for (Slot stream : streams)
            {
                var instance = new Instance(stream.step(), stream.scope());
                Assertions.assertEquals(Set.of(), this.openItems.getOrDefault(instance, Set.of()), instance + " starts over with open items");
                Assertions.assertTrue(this.inFlight.stream().noneMatch(flight -> flight.slot().scope() instanceof Scope.Item item && Instance.of(item).equals(instance)), instance + " starts over while it runs");
                /* Nothing is late, nor to be read, because of what came before */
                this.times.keySet().removeIf(item -> Instance.of(item).equals(instance));
                this.keys.keySet().removeIf(slot -> Instance.of(slot).equals(instance));
            }
            if (Unit.segments(this.flow.flow().order()).allMatch(segment -> streams.contains(new Slot(segment.generator(), Scope.ROOT))))
                Assertions.assertFalse(this.heap.holdsItemValues(), "the heap holds values after a restart");
            this.generators.restarted(streams, ended);
        }

        private boolean retain(Slot slot)
        {
            return this.heap.retain(slot, this.accumulators.getOrDefault(slot.step(), 0));
        }

        /**
         * Invariants 7 and 8, and the comparison with {@code SerialLoop}.
         */
        private void checkEnd() throws Exception
        {
            Assertions.assertEquals(this.flow.failure().isPresent(), this.failed);
            if (this.failed)
                return;

            Assertions.assertEquals(Scheduler.Status.FINISHED, this.scheduler.status());
            Assertions.assertTrue(this.inFlight.isEmpty());
            Assertions.assertFalse(this.heap.holdsItemValues(), "the heap holds values of an item");
            Assertions.assertEquals(Map.of(), this.folded, "an accumulation wasn't given to its last batch");
            this.generators.runDone();
            if (this.flow.flow().times().isEmpty())
                this.checkDone(true);
            Unit.segments(this.flow.flow().order())
                .map(Unit.Segment::generator)
                .filter(generator -> this.flow.flow().enclosingOf(generator).isEmpty())
                .forEach(generator -> Assertions.assertTrue(this.closedStreams.contains(new Instance(generator, Scope.ROOT)), "stream " + generator + " never closed"))
            ;
            for (Instance instance : this.activations.keySet())
                Assertions.assertTrue(this.closedStreams.contains(instance), "stream " + instance + " never closed");
            this.openItems.forEach((generator, open) -> Assertions.assertEquals(Set.of(), open, "items of " + generator + " never closed"));
            var expected = this.flow.oracle() == Oracle.TURNS ? this.followed() : this.flow.expected();
            for (String identifier : this.flow.collected())
            {
                var collect = this.flow.flow().steps().values().stream().filter(step -> step instanceof Step.Collect(_, var name, _) && name.equals(identifier)).findFirst().orElseThrow();
                boolean isLeftOut = this.isEnding && !this.startedParts.contains(this.parts.get(collect.id()));
                Assertions.assertEquals(!isLeftOut && expected.has(identifier), this.output.has(identifier), identifier);
                if (this.output.has(identifier) && this.flow.oracle() != Oracle.MODEL)
                    Assertions.assertEquals(expected.get(identifier), this.output.get(identifier), () -> identifier + ", after the turns " + this.turns + " then " + this.signals);
            }
        }

        private List<Requirement> requirements(Slot slot)
        {
            if (this.isActivation(slot) && ((Scope.Item) slot.scope()).index() > 0)
                return List.of();
            return this.flow.flow().requirements().get(slot.step());
        }

        private int maxParallelism(NodeId generator)
        {
            return switch (this.flow.flow().steps().get(generator)) {
                case Step.Generate generate -> generate.maxParallelism();
                case Step.Match match -> match.maxParallelism();
                default -> 1;
            };
        }

        /* The first slot of an item made from those of other streams isn't one */
        private boolean isActivation(Slot slot)
        {
            return slot.scope() instanceof Scope.Item item && item.generator().equals(slot.step()) && this.flow.flow().steps().get(slot.step()) instanceof Step.Generate;
        }
    }

    /**
     * One instance of a stream: its generator, run within one scope.
     */
    private record Instance(NodeId generator, Scope parent)
    {
        Scope.Item item(long index)
        {
            return new Scope.Item(this.parent, this.generator, index);
        }

        /**
         * @return the stream a generator activation belongs to
         */
        static Instance of(Slot activation)
        {
            return of((Scope.Item) activation.scope());
        }

        static Instance of(Scope.Item item)
        {
            return new Instance(item.generator(), item.parent());
        }
    }

    /**
     * What generators that start over together share, as those of a reader do: none ends before the others can't start over.
     */
    private static final class Sharing
    {
        private final List<Restarting> generators = new ArrayList<>();
        private int left;

        Sharing(int left)
        {
            this.left = left;
        }

        Restarting of(int items, Integer... restarts)
        {
            var generator = new Restarting(this, items, Set.of(restarts));
            this.generators.add(generator);
            return generator;
        }

        void start()
        {
            this.left--;
            this.generators.forEach(generator -> generator.isStartingOver = true);
        }
    }

    /**
     * Starts over as it's about to give some of its items, or to end, then goes on from the first that isn't done.
     */
    private static final class Restarting implements Generator<Integer>, Rewindable
    {
        private final Sharing shared;
        private final int items;
        private final Set<Integer> restarts;
        private final Set<Integer> done = new HashSet<>();
        private int next;
        private int readings;
        private boolean isStartingOver;

        Restarting(Sharing shared, int items, Set<Integer> restarts)
        {
            this.shared = shared;
            this.items = items;
            this.restarts = new HashSet<>(restarts);
        }

        @Override
        public Next<Integer> next()
        {
            boolean isAtEnd = this.next == this.items;
            if (!this.isStartingOver && this.shared.left > 0 && (this.restarts.remove(this.next) || isAtEnd))
                this.shared.start();
            if (this.isStartingOver)
                return Next.restart();
            if (isAtEnd)
                return Next.end();

            int item = this.next++;
            int reading = this.readings;
            return Next.item(item).onDone(() -> {
                Assertions.assertEquals(reading, this.readings, "item " + item + " was given before a restart, and is done after it");
                this.done.add(item);
            });
        }

        @Override
        public void rewind()
        {
            this.isStartingOver = false;
            this.readings++;
            this.next = 0;
            while (this.done.contains(this.next))
                this.next++;
        }
    }

    /**
     * Skips multiples of 3, and ends its stream by interrupting once its input is exhausted, as {@code ReaderGenerator}
     * does.
     */
    private static final class Skipping implements Generator<Integer>
    {
        private final Iterator<Integer> iterator;

        Skipping(List<Integer> values)
        {
            this.iterator = values.iterator();
        }

        @Override
        public Next<Integer> next()
        {
            if (!this.iterator.hasNext())
                throw interrupt();
            int value = this.iterator.next();
            return value % 3 == 0 ? Next.skip() : Next.item(value);
        }
    }
}
