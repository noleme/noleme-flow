package com.noleme.flow.internal;

import com.noleme.flow.Flow;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.OutputMap;
import com.noleme.flow.node.Node;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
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
 * scheduler's invariants are checked after every event, and every run must collect what {@link SerialLoop} collects.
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
     * A flow to replay, and what {@link SerialLoop} collects from it, or how it fails.
     */
    private record Case(String name, CompiledFlow flow, OptionalInt maxConcurrency, List<String> collected, OutputMap expected, Optional<Throwable> failure)
    {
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
            return new Case(name, flow, maxConcurrency, collected, expected, failure);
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
                }
            }

            if (isActivation(slot))
            {
                Assertions.assertEquals(this.items.getOrDefault(Instance.of(slot), 0L), ((Scope.Item) slot.scope()).index(), "items numbered with a gap");
                Assertions.assertTrue(this.inFlight.stream().noneMatch(f -> isActivation(f.slot()) && Instance.of(f.slot()).equals(Instance.of(slot))), "two activations at once");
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
                    var generator = this.heap.generator(item.generator(), item.parent());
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
        private void deliver(Flight flight)
        {
            switch (flight.outcome().orElse(null)) {
                case Outcome.Completed(var slot, var value) -> {
                    if (this.flow.flow().steps().get(slot.step()) instanceof Step.Collect(_, var identifier, _))
                        this.output.set(identifier, value);
                    this.heap.push(slot, value, this.flow.flow().consumersOf(slot.step()));
                    this.values.put(slot, value);
                }
                case Outcome.Generated(var slot, var generator, var next) -> {
                    var scope = (Scope.Item) slot.scope();
                    this.heap.keepGenerator(scope.generator(), scope.parent(), generator);
                    if (next instanceof Next.Item<?>(var value))
                    {
                        this.heap.push(slot, value, this.flow.flow().consumersOf(slot.step()));
                        this.values.put(slot, value);
                    }
                }
                case null, default -> {}
            }

            this.log.add("event " + flight.event());
            this.track(flight.event());
            var commands = this.scheduler.apply(flight.event());
            this.log.add("  -> " + commands);
            this.handle(commands);
        }

        private void track(Event event)
        {
            switch (event) {
                case Event.Ended(var slot, var ending) -> Assertions.assertNull(this.applied.put(slot, ending));
                case Event.Activated(var slot, var next) -> {
                    this.activations.merge(Instance.of(slot), 1L, Long::sum);
                    switch (next) {
                        /* The next activation is the same slot again */
                        case SKIP -> this.dispatched.remove(slot);
                        case END -> Assertions.assertNull(this.applied.put(slot, Ending.COMPLETED));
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
        private void handle(List<Command> commands)
        {
            for (Command command : commands)
            {
                switch (command) {
                    case Command.ItemClosed(var item) -> {
                        Assertions.assertTrue(this.openItems.get(new Instance(item.generator(), item.parent())).remove(item.index()), "item " + item + " closed twice, or never opened");
                        /* An item outlives the streams it started */
                        for (NodeId generator : this.nested.get(item.generator()))
                            Assertions.assertTrue(this.closedStreams.contains(new Instance(generator, item)), "item " + item + " closed before its stream " + generator);
                        this.retain(new Slot(item.generator(), item));
                        for (NodeId step : this.members.get(item.generator()))
                            this.retain(new Slot(step, item));
                    }
                    case Command.StreamClosed(var generator, var parent) -> {
                        var instance = new Instance(generator, parent);
                        Assertions.assertTrue(this.closedStreams.add(instance), "stream " + instance + " closed twice");
                        Assertions.assertTrue(this.openItems.getOrDefault(instance, Set.of()).isEmpty(), "stream " + instance + " closed with open items");
                    }
                    case Command.Dispatch dispatch -> Assertions.fail("dispatches are pulled, not pushed: " + dispatch);
                }
            }
        }

        private void retain(Slot slot)
        {
            this.heap.retain(slot, this.accumulators.getOrDefault(slot.step(), 0));
        }

        /**
         * Invariants 7 and 8, and the comparison with {@link SerialLoop}.
         */
        private void checkEnd()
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
            Assertions.assertTrue(this.heap.holdsRootValuesOnly(), "the heap holds values of an item");
            for (Unit unit : this.flow.flow().order())
            {
                if (unit instanceof Unit.Segment segment)
                    Assertions.assertTrue(this.closedStreams.contains(new Instance(segment.generator(), Scope.ROOT)), "stream " + segment.generator() + " never closed");
            }
            for (Instance instance : this.activations.keySet())
                Assertions.assertTrue(this.closedStreams.contains(instance), "stream " + instance + " never closed");
            this.openItems.forEach((generator, open) -> Assertions.assertEquals(Set.of(), open, "items of " + generator + " never closed"));
            for (String identifier : this.flow.collected())
            {
                Assertions.assertEquals(this.flow.expected().has(identifier), this.output.has(identifier), identifier);
                if (this.output.has(identifier))
                    Assertions.assertEquals(this.flow.expected().get(identifier), this.output.get(identifier), identifier);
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
