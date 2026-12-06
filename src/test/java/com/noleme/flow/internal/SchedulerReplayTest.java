package com.noleme.flow.internal;

import com.noleme.flow.Flow;
import com.noleme.flow.Latest;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.OutputMap;
import com.noleme.flow.node.Node;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.InstantSource;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Random;
import java.util.Set;
import java.util.function.IntSupplier;
import java.util.function.IntUnaryOperator;
import java.util.stream.IntStream;

import static com.noleme.flow.interruption.InterruptionException.interrupt;

/**
 * Replays representative flows in many orders of events, the way a loop would drive the scheduler: it executes each
 * dispatched slot with inputs from a heap it keeps, then hands the outcomes back in an order of its choosing. The
 * scheduler's invariants are checked after every event, and every run must collect what {@link SerialLoop} collects. What
 * related streams compute depends on the order: {@link SerialLoop} then follows the order of the run, when turns can.
 * Small flows are run in every order, larger ones in seeded random orders.
 */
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
                    twoAccumulators(6, parallelism), nested(4, 5, parallelism), threeLevels(List.of(List.of(List.of(1, 2), List.of()), List.of(List.of(3))), parallelism)
                );
                Case failing = Case.of("failures", maxConcurrency, orders(6, parallelism), failures(6, parallelism), nestedFailures(4, parallelism));
                for (Case flow : List.of(all, failing))
                {
                    for (int seed = 0; seed < SEEDS; seed++)
                    {
                        var random = new Random(seed);
                        new Replay(
                            flow,
                            random::nextInt,
                            () -> random.nextBoolean() ? Integer.MAX_VALUE : random.nextInt(1, 4),
                            "parallelism " + parallelism + ", seed " + seed
                        ).run();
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
                    var random = new Random(seed);
                    new Replay(flow, random::nextInt, () -> random.nextBoolean() ? Integer.MAX_VALUE : random.nextInt(1, 4), "seed " + seed).run();
                }
            }
        }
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
            .join(Latest.of(status), (i, latest) -> i + latest.orElse(0)).name("latest-join")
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
            .join(Latest.of(status), (i, latest) -> i * 100 + latest.orElse(0)).name("both-join")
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
            .join(Latest.of(far), (i, latest) -> i * 10 + latest.orElse(0)).name("near")
        ;
        var all = Flow.stream(() -> new IterableGenerator<>(range(1))).setMaxParallelism(parallelism).name("chain-gen")
            .join(Latest.of(near), (i, latest) -> i * 100 + latest.orElse(0)).name("chain-join")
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
                .join(Latest.of(status), (i, latest) -> i * 100 + latest.orElse(0)).name(name + "-join")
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
    private enum Oracle
    {
        /* What SerialLoop collects, whatever the order */
        SERIAL,
        /* What SerialLoop collects in the turns the run took: for streams that run one item at a time, each reading one latest value */
        TURNS,
        /* Nothing: no sequence of turns may do the same. Each value read, each accumulation and each closing is still checked */
        MODEL,
    }

    /**
     * A flow to replay, and what {@link SerialLoop} collects from it, or how it fails.
     */
    private record Case(String name, CompiledFlow flow, OptionalInt maxConcurrency, List<String> collected, Oracle oracle, OutputMap expected, Optional<Throwable> failure)
    {
        static Case inTurns(String name, OptionalInt maxConcurrency, Part... parts) throws Exception
        {
            return of(name, maxConcurrency, parts).with(Oracle.TURNS);
        }

        static Case modelled(String name, OptionalInt maxConcurrency, Part... parts) throws Exception
        {
            return of(name, maxConcurrency, parts).with(Oracle.MODEL);
        }

        private Case with(Oracle oracle)
        {
            return new Case(this.name, this.flow, this.maxConcurrency, this.collected, oracle, this.expected, this.failure);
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
                new SerialLoop(flow, Heap::new).run(Input.empty(), expected);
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
     * A dispatched slot, executed when it was dispatched, with the event the loop hands back once it's chosen.
     */
    private record Flight(Slot slot, Optional<Outcome> outcome, Event event) {}

    /**
     * One run of a flow, as a loop drives it, checking the scheduler's invariants after every event.
     */
    private static final class Replay
    {
        private final Case flow;
        private final IntUnaryOperator choose;
        private final IntSupplier capacity;
        private final String order;
        private final Scheduler scheduler;
        private final Heap heap = new Heap();
        private final Generators generators = new Generators();
        /* The items whose callback ran */
        private final Set<Scope.Item> done = new HashSet<>();
        private final OutputMap output = new OutputMap();
        private final List<Flight> inFlight = new ArrayList<>();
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
        /* Streams whose generator is done, and those a signal ended */
        private final Set<NodeId> exhausted = new HashSet<>();
        private final Set<NodeId> stopped = new HashSet<>();
        /* The turns this run amounts to: signals apart, since an item generated before one may run after it */
        private final List<NodeId> turns = new ArrayList<>();
        private final List<NodeId> signals = new ArrayList<>();
        private boolean failed;
        private boolean errorDispatched;

        Replay(Case flow, IntUnaryOperator choose, IntSupplier capacity, String order)
        {
            this.flow = flow;
            this.choose = choose;
            this.capacity = capacity;
            this.order = order;
            this.scheduler = new Scheduler(flow.flow(), flow.maxConcurrency());
            for (Step step : flow.flow().steps().values())
            {
                if (step instanceof Step.Accumulate(_, _, var input))
                    this.accumulators.merge(input, 1, Integer::sum);
                if (step instanceof Step.CombineLatest(_, _, _, var read))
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
                this.dispatch();
                while (this.scheduler.status() == Scheduler.Status.RUNNING || this.scheduler.status() == Scheduler.Status.DRAINING)
                {
                    this.deliver(this.inFlight.remove(this.choose.applyAsInt(this.inFlight.size())));
                    this.dispatch();
                }
                this.checkEnd();
            }
            catch (Throwable e) {
                throw new AssertionError(this.flow.name() + " " + this.flow.maxConcurrency() + ", " + this.order + ":\n  " + String.join("\n  ", this.log), e);
            }
        }

        private void dispatch()
        {
            for (Command.Dispatch dispatch : this.scheduler.poll(this.capacity.getAsInt()))
            {
                this.log.add("dispatch " + dispatch);
                this.checkDispatch(dispatch);
                this.inFlight.add(this.execute(dispatch));
            }

            /* Invariants 4, 6 and 8 */
            var status = this.scheduler.status();
            Assertions.assertTrue(this.inFlight.size() <= this.flow.maxConcurrency().orElse(Integer.MAX_VALUE), "too many slots in flight");
            Assertions.assertNotEquals(Scheduler.Status.STALLED, status, () -> this.scheduler.stall().orElse(""));
            Assertions.assertEquals(!this.inFlight.isEmpty(), status == Scheduler.Status.RUNNING || status == Scheduler.Status.DRAINING, "in flight: " + this.inFlight.size() + ", " + status);
            Assertions.assertEquals(this.failed && !this.inFlight.isEmpty(), status == Scheduler.Status.DRAINING);
            for (var stream : this.openItems.entrySet())
            {
                long activation = this.inFlight.stream().filter(f -> isActivation(f.slot()) && Instance.of(f.slot()).equals(stream.getKey())).count();
                Assertions.assertTrue(stream.getValue().size() + activation <= this.maxParallelism(stream.getKey().generator()), "too many items of " + stream.getKey() + " open");
            }
        }

        /**
         * Invariants 1, 2, 3, 5 and 8, for a slot as it's handed out.
         */
        private void checkDispatch(Command.Dispatch dispatch)
        {
            Slot slot = dispatch.slot();
            Assertions.assertFalse(this.failed, "dispatched after a failure");
            Assertions.assertTrue(this.dispatched.add(slot), "dispatched twice");
            Assertions.assertEquals(Optional.empty(), this.scheduler.ending(slot), "dispatched after it ended");

            Scope waitsIn = isActivation(slot) ? ((Scope.Item) slot.scope()).parent() : slot.scope();
            for (Requirement requirement : this.requirements(slot))
            {
                switch (requirement) {
                    case Requirement.SameScope(var step) -> this.assertMet(new Slot(step, waitsIn));
                    case Requirement.Enclosing(var step, var level) -> this.assertMet(new Slot(step, waitsIn.ancestor(level)));
                    case Requirement.StreamClosed(_, var generator) -> Assertions.assertTrue(this.closedStreams.contains(this.instance(generator, waitsIn)), "dispatched before " + generator + " closed");
                    case Requirement.Matched _, Requirement.WindowClosed _, Requirement.Passed _ -> Assertions.fail("the scheduler doesn't run timed streams");
                }
            }

            if (isActivation(slot))
            {
                Assertions.assertEquals(this.items.getOrDefault(Instance.of(slot), 0L), ((Scope.Item) slot.scope()).index(), "items numbered with a gap");
                Assertions.assertTrue(this.inFlight.stream().noneMatch(f -> isActivation(f.slot()) && Instance.of(f.slot()).equals(Instance.of(slot))), "two activations at once");
                Assertions.assertFalse(this.stopped.contains(slot.step()), "generates after the signal that ends it");
                Assertions.assertFalse(this.servesNobody(slot.step()), "generates after the streams it serves closed");
            }
            if (this.flow.flow().steps().get(slot.step()) instanceof Step.Accumulate(_, _, var input))
                Assertions.assertEquals(this.items.getOrDefault(this.instance(this.flow.flow().generatorOf(input).orElseThrow(), slot.scope()), 0L), dispatch.items());
        }

        /**
         * @return the instance of the generator's stream that runs within {@code scope} or a scope enclosing it
         */
        private Instance instance(NodeId generator, Scope scope)
        {
            return new Instance(generator, scope.ancestor(this.flow.flow().enclosingOf(generator)));
        }

        private void assertMet(Slot required)
        {
            var ending = Optional.ofNullable(this.applied.get(required)).or(() -> this.scheduler.ending(required));
            Assertions.assertTrue(ending.isPresent(), "dispatched before " + required + " ended");
            Assertions.assertEquals(Ending.COMPLETED, ending.get(), "dispatched before " + required + " completed");
        }

        /**
         * @return whether a stream only serves others, and all of them closed
         */
        private boolean servesNobody(NodeId generator)
        {
            var served = this.flow.flow().serves().getOrDefault(generator, List.of());
            return !served.isEmpty() && served.stream().allMatch(other -> this.closedStreams.contains(new Instance(other, Scope.ROOT)));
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
         * Translates what just happened to turns of {@link SerialLoop}: a stream that reads a latest value takes its turn
         * as it reads it, one that is read as its value completes, and one that ends another as its signal does.
         */
        private void turn(Slot slot, boolean dispatch)
        {
            if (this.flow.oracle() != Oracle.TURNS)
                return;

            var step = this.flow.flow().steps().get(slot.step());
            NodeId stream = ((Scope.Item) slot.scope()).generator();
            boolean reads = this.members.get(stream).stream().anyMatch(member -> this.flow.flow().steps().get(member) instanceof Step.CombineLatest);
            if (dispatch)
            {
                if (step instanceof Step.CombineLatest)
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
            else if (isActivation(slot) && !reads && !this.flow.flow().serves().containsKey(stream))
                this.turns.add(stream);
        }

        /**
         * What {@link SerialLoop} collects when it takes the turns of this run, then goes on as it does by default.
         */
        private OutputMap followed() throws Exception
        {
            var script = new ArrayDeque<>(this.turns);
            script.addAll(this.signals);
            int[] declined = { 0 };
            var output = new OutputMap();
            new SerialLoop(this.flow.flow(), Heap::new, Optional.of(generator -> {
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
            }), InstantSource.system()).run(Input.empty(), output);
            return output;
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
                if (slot.scope() instanceof Scope.Item item && isActivation(slot))
                {
                    var generator = this.generators.get(Generators.streamOf(item));
                    List<Object> inputs = generator.isPresent() ? List.of() : this.consume(step, item.parent());
                    outcome = StepExecution.execute(step, slot, inputs, Input.empty(), generator);
                }
                else if (step instanceof Step.Accumulate(_, _, var input))
                {
                    NodeId generator = this.flow.flow().generatorOf(input).orElseThrow();
                    var received = this.heap.consumeAll(input, generator, slot.scope(), dispatch.items());
                    /* Invariant 5: exactly the items whose branch completed, in generation order */
                    List<Object> expected = new ArrayList<>();
                    for (long k = 0; k < dispatch.items(); k++)
                    {
                        var item = new Slot(input, new Scope.Item(slot.scope(), generator, k));
                        if (this.values.containsKey(item))
                            expected.add(this.values.get(item));
                    }
                    Assertions.assertEquals(expected, received, "accumulator " + slot.step() + " received other items");
                    outcome = StepExecution.execute(step, slot, List.of(received), Input.empty(), Optional.empty());
                }
                else if (step instanceof Step.CombineLatest(_, _, _, var read))
                {
                    var inputs = this.consume(step, slot.scope());
                    inputs.add(this.readLatest(read, slot.step()));
                    this.turn(slot, true);
                    outcome = StepExecution.execute(step, slot, inputs, Input.empty(), Optional.empty());
                }
                else
                    outcome = StepExecution.execute(step, slot, this.consume(step, slot.scope()), Input.empty(), Optional.empty());

                return new Flight(slot, Optional.of(outcome), Event.of(outcome));
            }
            /* An actor's Error escapes execute: the loop turns it into an event that fails the run */
            catch (AssertionError e) {
                if (!"root error".equals(e.getMessage()))
                    throw e;
                this.errorDispatched = true;
                return new Flight(slot, Optional.empty(), new Event.Aborted(slot, e));
            }
        }

        private List<Object> consume(Step step, Scope scope)
        {
            List<Object> inputs = new ArrayList<>();
            for (NodeId input : step.inputs())
                inputs.add(this.heap.consume(input, scope));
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
                case Outcome.Generated(var slot, var generator, var next) -> {
                    var scope = (Scope.Item) slot.scope();
                    this.generators.created(Generators.streamOf(scope), generator);
                    if (next instanceof Next.Item<?>(var value, _))
                    {
                        this.generators.generated(scope, () -> Assertions.assertTrue(this.done.add(scope), "item " + scope + " is done twice"));
                        this.keep(slot, value);
                    }
                }
                case null, default -> {}
            }

            this.log.add("event " + flight.event());
            this.track(flight.event());
            var commands = this.scheduler.apply(flight.event());
            this.log.add("  -> " + commands);
            this.handle(commands);
            /* Nothing else lets go of an item */
            if (!this.failed && (!commands.isEmpty() || !this.latest.isEmpty()))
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
            int consumers = this.flow.flow().consumersOf(slot.step());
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
            if (event instanceof Event.Activated(var slot, var next) && next == Event.Yield.ITEM)
                this.turn(slot, false);

            switch (event) {
                case Event.Ended(var slot, var ending) -> {
                    Assertions.assertNull(this.applied.put(slot, ending));
                    if (ending == Ending.COMPLETED && this.flow.flow().stops().containsKey(slot.step()))
                        this.stopped.add(this.flow.flow().stops().get(slot.step()));
                    if (isActivation(slot))
                        this.exhausted.add(slot.step());
                }
                case Event.Activated(var slot, var next) -> {
                    this.activations.merge(Instance.of(slot), 1L, Long::sum);
                    switch (next) {
                        /* The next activation is the same slot again */
                        case SKIP -> this.dispatched.remove(slot);
                        case END -> {
                            Assertions.assertNull(this.applied.put(slot, Ending.COMPLETED));
                            this.exhausted.add(slot.step());
                        }
                        case ITEM -> {
                            Assertions.assertNull(this.applied.put(slot, Ending.COMPLETED));
                            this.items.merge(Instance.of(slot), 1L, Long::sum);
                            if (!this.failed)
                                Assertions.assertTrue(this.openItems.computeIfAbsent(Instance.of(slot), _ -> new HashSet<>()).add(((Scope.Item) slot.scope()).index()));
                        }
                    }
                }
                case Event.Aborted _ -> this.failed = true;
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
                    case Command.ItemClosed(var item) -> {
                        Assertions.assertTrue(this.openItems.get(new Instance(item.generator(), item.parent())).remove(item.index()), "item " + item + " closed twice, or never opened");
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
                        Assertions.assertTrue(this.closedStreams.add(instance), "stream " + instance + " closed twice");
                        Assertions.assertTrue(this.openItems.getOrDefault(instance, Set.of()).isEmpty(), "stream " + instance + " closed with open items");
                        Assertions.assertTrue(
                            this.exhausted.contains(generator) || this.stopped.contains(generator) || this.servesNobody(generator) || !this.activations.containsKey(instance),
                            "stream " + instance + " closed, and nothing ended it"
                        );
                    }
                    case Command.Dispatch dispatch -> Assertions.fail("dispatches are pulled, not pushed: " + dispatch);
                }
            }
        }

        private boolean retain(Slot slot)
        {
            return this.heap.retain(slot, this.accumulators.getOrDefault(slot.step(), 0));
        }

        /**
         * Invariants 7 and 8, and the comparison with {@link SerialLoop}.
         */
        private void checkEnd() throws Exception
        {
            Assertions.assertEquals(Scheduler.Status.FINISHED, this.scheduler.status());
            Assertions.assertTrue(this.inFlight.isEmpty());

            if (this.flow.failure().isPresent())
            {
                var cause = this.scheduler.failure().orElseThrow().cause();
                if (this.errorDispatched)
                    Assertions.assertEquals("root error", cause.getMessage(), "an Error was dispatched, and doesn't win");
                else
                    Assertions.assertInstanceOf(Exception.class, cause);
                return;
            }

            Assertions.assertEquals(Optional.empty(), this.scheduler.failure());
            Assertions.assertFalse(this.heap.holdsItemValues(), "the heap holds values of an item");
            this.generators.runDone();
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
                Assertions.assertEquals(expected.has(identifier), this.output.has(identifier), identifier);
                if (this.output.has(identifier) && this.flow.oracle() != Oracle.MODEL)
                    Assertions.assertEquals(expected.get(identifier), this.output.get(identifier), () -> identifier + ", after the turns " + this.turns + " then " + this.signals);
            }
        }

        private List<Requirement> requirements(Slot slot)
        {
            if (isActivation(slot) && ((Scope.Item) slot.scope()).index() > 0)
                return List.of();
            return this.flow.flow().requirements().get(slot.step());
        }

        private int maxParallelism(NodeId generator)
        {
            return ((Step.Generate) this.flow.flow().steps().get(generator)).maxParallelism();
        }
    }

    private static boolean isActivation(Slot slot)
    {
        return slot.scope() instanceof Scope.Item item && item.generator().equals(slot.step());
    }

    /**
     * One instance of a stream: its generator, run within one scope.
     */
    private record Instance(NodeId generator, Scope parent)
    {
        /**
         * @return the stream a generator activation belongs to
         */
        static Instance of(Slot activation)
        {
            var item = (Scope.Item) activation.scope();
            return new Instance(item.generator(), item.parent());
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
