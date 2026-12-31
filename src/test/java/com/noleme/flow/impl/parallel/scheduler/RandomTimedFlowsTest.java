package com.noleme.flow.impl.parallel.scheduler;

import com.noleme.flow.Concurrency;
import com.noleme.flow.DeadLetter;
import com.noleme.flow.Endable;
import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.actor.accumulator.Accumulator;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.compiler.RunningFlow;
import com.noleme.flow.impl.parallel.LoopRun;
import com.noleme.flow.impl.pipeline.SerialRun;
import com.noleme.flow.internal.compiler.Compiler;
import com.noleme.flow.internal.execution.StepFailure;
import com.noleme.flow.internal.heap.Heap;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.internal.model.EventTime;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.io.output.OutputMap;
import com.noleme.flow.node.Node;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.function.ToIntFunction;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.noleme.flow.interruption.InterruptionException.interrupt;

/**
 * Random flows over two or three timed streams, on both runtimes. What must come out is worked out from everything the
 * streams have, not from what was read of them: a stream that isn't read far enough shows.
 */
@Timeout(120)
class RandomTimedFlowsTest
{
    private static final int SEEDS = 1_000;
    /* Of the items that only follow the others, so that a stream that stops has nothing before them left to answer */
    private static final String FILLER = "last-";
    private static final String NOISE = "noise";
    private static final Duration HANGS = Duration.ofSeconds(10);

    /**
     * What runs a flow.
     */
    enum Loop { SERIAL, SERIAL_IN_RANDOM_TURNS, SCHEDULER_IN_RANDOM_ORDER, PARALLEL }

    /**
     * What the streams of a flow do.
     */
    enum Streams
    {
        /* Each returns its last item, then ends. Some items are late */
        END,
        /* Each ends or stops, long after the items that count. One without a life of its own may also go on for ever */
        END_OR_STOP,
        /* Each is read over several runs: all but the last one stop, are halted, are asked to end or fail, at a random point */
        RESTART,
        /* Each may be quiet for so long that the others don't wait for it */
        GO_QUIET,
    }

    /**
     * Which items of a stream run in order.
     */
    enum Lanes { NONE, ONE, BY_KEY }

    /* Each sink gets exactly what its steps mean, and each item is done once */
    @ParameterizedTest
    @EnumSource
    void testEverythingComesOut(Loop loop)
    {
        check(Streams.END, loop);
    }

    @ParameterizedTest
    @EnumSource
    void testWhatComesBeforeAStopComesOut(Loop loop)
    {
        check(Streams.END_OR_STOP, loop);
    }

    /* Each run starts from the first item of each stream that isn't done: nothing is lost, and each item reads the same */
    @ParameterizedTest
    @EnumSource
    void testNothingIsLostAcrossRuns(Loop loop)
    {
        check(Streams.RESTART, loop);
    }

    /* What doesn't wait may miss something, but nothing comes twice, and everything is done */
    @ParameterizedTest
    @EnumSource
    void testQuietStreamsDontHoldAnything(Loop loop)
    {
        check(Streams.GO_QUIET, loop);
    }

    private static void check(Streams streams, Loop loop)
    {
        check(streams, loop, 0, SEEDS);
    }

    static void check(Streams streams, Loop loop, int from, int to)
    {
        int runs = 0;
        List<String> failures = new ArrayList<>();
        for (int seed = from; seed < to; seed++)
        {
            var graph = new Graph(new Random(seed), streams);
            var flow = Compiler.compile(graph.ends);
            var left = mayBeLeft(flow);
            graph.sources.forEach(source -> source.mayBeLeft = left.contains(source.name));
            var endless = new Random(seed ^ 0x2545f491);
            for (Source source : graph.sources)
                source.isEndless = streams == Streams.END_OR_STOP && flow.users().keySet().stream().anyMatch(id -> id.name().equals(Optional.of(source.name))) && endless.nextBoolean();
            runs++;
            try {
                if (streams == Streams.RESTART)
                    checkRestarts(graph, flow, loop, seed);
                else
                    checkOneRun(graph, flow, loop, seed);
            }
            catch (Exception | AssertionError e) {
                /* The harness tells what led to the failure, which is its cause */
                failures.add("seed " + seed + ": " + (e.getCause() == null ? e : e.getCause() + "\n" + e) + "\n  " + String.join("\n  ", graph.text));
                /* Each takes a while, and leaves its threads behind */
                if (e instanceof TimeoutException)
                    break;
            }
        }
        if (!failures.isEmpty())
            Assertions.fail(failures.size() + " of " + runs + " flows fail. The smallest, " + failures.stream().min(Comparator.comparing(String::length)).get());
        Assertions.assertEquals(to - from, runs);
    }

    /**
     * A stream without a life of its own ends where it is once those that use it are over. Its items aren't done, and neither
     * is what they read: another run may need them.
     *
     * @return the names of the sources whose items may not be done
     */
    private static Set<String> mayBeLeft(CompiledFlow flow)
    {
        Set<NodeId> left = new HashSet<>();
        flow.users().keySet().forEach(stream -> left.addAll(sources(stream, flow)));
        /* The last value of all may have nothing after it, if it's made from others: it's there for another run too */
        for (Step step : flow.steps().values())
        {
            if (step instanceof Step.CombineWithin(_, _, _, var latest, var span, _) && span.before().equals(EventTime.FOREVER) && !(flow.steps().get(flow.generatorOf(latest.value()).orElseThrow()) instanceof Step.Generate))
                left.addAll(sources(flow.generatorOf(latest.value()).orElseThrow(), flow));
        }
        boolean isMore = !left.isEmpty();
        while (isMore)
        {
            isMore = false;
            for (Step step : flow.steps().values())
            {
                if (step instanceof Step.CombineWithin(var id, _, _, var latest, _, _) && sources(flow.generatorOf(id).orElseThrow(), flow).stream().anyMatch(left::contains))
                    isMore |= left.addAll(sources(flow.generatorOf(latest.value()).orElseThrow(), flow));
            }
        }
        return left.stream().flatMap(id -> id.name().stream()).collect(Collectors.toSet());
    }

    private static Set<NodeId> sources(NodeId stream, CompiledFlow flow)
    {
        if (flow.steps().get(stream) instanceof Step.Generate)
            return Set.of(stream);
        return flow.steps().get(stream).inputs().stream()
            .flatMap(input -> sources(flow.generatorOf(input).orElseThrow(), flow).stream())
            .collect(Collectors.toSet())
        ;
    }

    private static void checkOneRun(Graph graph, CompiledFlow flow, Loop loop, int seed) throws Exception
    {
        run(flow, loop, seed);

        for (Sink sink : graph.sinks)
        {
            var got = graph.got(sink);
            if (graph.streams != Streams.GO_QUIET)
                Assertions.assertEquals(sink.expected().stream().filter(id -> !id.contains(FILLER)).sorted().toList(), got.stream().filter(id -> !id.contains(FILLER)).sorted().toList(), sink.name());
            else
            {
                Assertions.assertEquals(got.size(), Set.copyOf(got).size(), () -> sink.name() + " got something twice: " + got);
                if (!sink.isAggregate())
                    Assertions.assertTrue(sink.expected().containsAll(got), () -> sink.name() + " got what isn't there: " + got);
            }
        }
        if (graph.streams != Streams.GO_QUIET)
            graph.checkOrders();
        graph.checkLanes();
        Assertions.assertEquals(List.of(), graph.problems);

        for (Source source : graph.sources)
        {
            for (int i = 0; i < source.read; i++)
            {
                int done = source.done.getOrDefault(i, 0);
                boolean isLeft = done == 0 && (source.mayBeLeft || source.items.get(i).id.startsWith(FILLER));
                Assertions.assertTrue(done == 1 || isLeft, source.items.get(i) + " is done " + done + " times");
            }
        }
    }

    private static void checkRestarts(Graph graph, CompiledFlow flow, Loop loop, int seed) throws Exception
    {
        var random = new Random(seed ^ 0x5bd1e995);
        var ends = new Random(seed ^ 0x3c6ef372);
        int runs = 2 + random.nextInt(3);
        for (int run = 0; run < runs; run++)
        {
            boolean isLast = run == runs - 1;
            for (Source source : graph.sources)
                source.restart(random, isLast);
            /* The harness reports failures its own way */
            boolean fails = !isLast && loop != Loop.SCHEDULER_IN_RANDOM_ORDER && random.nextInt(2) == 0;
            graph.writesLeft.set(fails ? random.nextInt(12) : Integer.MAX_VALUE);
            /* The replays of the scheduler aren't asked to end here, as another test covers this */
            boolean isToldToEnd = !isLast && loop != Loop.SCHEDULER_IN_RANDOM_ORDER && ends.nextInt(3) == 0;
            int endsAt = isToldToEnd ? ends.nextInt(40) : Integer.MAX_VALUE;
            graph.text.add("run " + run + (fails ? ", which fails" : "") + (isToldToEnd ? ", asked to end at call " + endsAt : "") + ": " + graph.sources.stream().map(source -> source.name + " from " + source.from + " to " + source.stopsAt).toList());
            try {
                if (isToldToEnd)
                    runUntilTold(graph, loop, endsAt, ends);
                else
                    run(flow, loop, seed + run);
            }
            catch (StepFailure | com.noleme.flow.compiler.RunException e) {
                if (!fails || !(root(e) instanceof IOException))
                    throw e;
            }
        }

        for (Sink sink : graph.sinks)
        {
            var got = Set.copyOf(graph.got(sink));
            var missing = new HashSet<>(sink.expected());
            missing.removeAll(got);
            Assertions.assertEquals(Set.of(), missing, () -> sink.name() + " never got them, but " + got);
            /* A window may be told again with what an earlier run didn't have */
            if (!sink.isAggregate())
                Assertions.assertTrue(sink.expected().containsAll(got), () -> sink.name() + " got what isn't there: " + got);
        }
        Assertions.assertEquals(List.of(), graph.problems);
        for (Source source : graph.sources)
        {
            for (int i = 0; i < source.read && !source.mayBeLeft; i++)
                Assertions.assertTrue(source.done.containsKey(i), source.items.get(i) + " isn't done");
        }
    }

    /**
     * Runs the flow through the public API, as the internal loops can't be asked to end.
     *
     * @param endsAt the number of calls to the generators of the flow after which the run is asked to end
     */
    private static void runUntilTold(Graph graph, Loop loop, int endsAt, Random random) throws Exception
    {
        var nodes = graph.ends.toArray(Node[]::new);
        var concurrency = random.nextBoolean() ? Concurrency.Strategy.UNBOUNDED : Concurrency.of(1 + random.nextInt(3));
        var runtime = loop == Loop.PARALLEL ? Flow.createParallel(concurrency, nodes) : Flow.createPipeline(nodes);
        var run = new CompletableFuture<RunningFlow>();
        graph.end = () -> run.join().end();
        graph.callsLeft.set(endsAt);
        run.complete(runtime.start());
        try {
            inTime(run.join()::output);
        }
        finally {
            graph.callsLeft.set(Integer.MAX_VALUE);
        }
    }

    static void run(CompiledFlow flow, Loop loop, int seed) throws Exception
    {
        var random = new Random(seed * 31L + 7);
        var maxConcurrency = random.nextBoolean() ? OptionalInt.empty() : OptionalInt.of(1 + random.nextInt(3));
        inTime(() -> {
            switch (loop) {
                case SERIAL -> SerialRun.of(flow);
                case SERIAL_IN_RANDOM_TURNS -> SerialRun.of(flow, Heap::new, Optional.of(_ -> random.nextBoolean()), InstantSource.system());
                case SCHEDULER_IN_RANDOM_ORDER -> {
                    var replayed = new SchedulerReplayTest.Case("flow", flow, maxConcurrency, List.of(), SchedulerReplayTest.Oracle.MODEL, new OutputMap(), Optional.empty()).inBatchesOf(1 + seed % 3);
                    new SchedulerReplayTest.Replay(replayed, random::nextInt, () -> Integer.MAX_VALUE, "in a random order").run();
                }
                case PARALLEL -> LoopRun.of(flow, maxConcurrency);
            }
            return null;
        });
    }

    private static void inTime(Callable<?> body) throws Exception
    {
        var run = new FutureTask<>(body);
        var thread = Thread.ofPlatform().daemon().start(run);
        try {
            run.get(HANGS.toMillis(), TimeUnit.MILLISECONDS);
        }
        catch (TimeoutException _) {
            thread.interrupt();
            throw new TimeoutException("the run doesn't end");
        }
        catch (ExecutionException e) {
            if (e.getCause() instanceof Error error)
                throw error;
            throw (Exception) e.getCause();
        }
    }

    private static Throwable root(Throwable error)
    {
        return error.getCause() == null ? error : root(error.getCause());
    }

    private static Duration seconds(long seconds)
    {
        return Duration.ofSeconds(seconds);
    }

    /**
     * @param at when it happened, in seconds
     * @param before how far its stream was when it came
     */
    private record Item(String id, int key, long at, long before)
    {
        /* What is made from others is never late */
        Item(String id, int key, long at)
        {
            this(id, key, at, Long.MIN_VALUE);
        }

        static Item pair(Item left, Item right)
        {
            return new Item("(" + left.id + "&" + right.id + ")", left.key, Math.max(left.at, right.at));
        }

        static Item window(long end, Collection<Item> items)
        {
            return new Item("[" + end + ":" + items.stream().map(Item::id).sorted().collect(Collectors.joining(",")) + "]", 0, end);
        }

        boolean isLate()
        {
            return this.at < this.before;
        }

        /**
         * @return whether another item is in this one's window
         */
        boolean finds(Item other, long before, long after)
        {
            return !this.isLate() && !other.isLate() && this.key == other.key && other.at >= this.at - before && other.at <= this.at + after;
        }

        Instant time()
        {
            return Instant.ofEpochSecond(this.at);
        }
    }

    /**
     * A step, and what comes out of it over all that the streams have.
     *
     * @param stream which stream it runs in
     * @param isAggregate whether some of it is made from as much as there was
     */
    private record Told(String name, FlowOut<Item> node, List<Item> items, int stream, boolean isAggregate) {}

    private record Sink(String name, List<String> expected, boolean isAggregate) {}

    private static final class Graph
    {
        private final Random random;
        private final Streams streams;
        private final List<Source> sources = new ArrayList<>();
        private final List<Told> told = new ArrayList<>();
        private int streamCount;
        /* For each stream made from others, those */
        private final Map<Integer, Set<Integer>> origins = new HashMap<>();
        /* For each stream, those whose items have to be done before its own */
        private final Map<Integer, Set<Integer>> followers = new HashMap<>();

        private final List<Node> ends = new ArrayList<>();
        private final List<Sink> sinks = new ArrayList<>();
        private final List<String> text = new ArrayList<>();

        private final List<String> log = Collections.synchronizedList(new ArrayList<>());
        private final List<String> problems = Collections.synchronizedList(new ArrayList<>());
        private final List<Runnable> orders = new ArrayList<>();
        private final List<Runnable> laneOrders = new ArrayList<>();
        private final AtomicInteger writesLeft = new AtomicInteger(Integer.MAX_VALUE);
        /* The number of calls to the generators before the run is asked to end, and the function that asks it to */
        private final AtomicInteger callsLeft = new AtomicInteger(Integer.MAX_VALUE);
        private volatile Runnable end = () -> {};

        Graph(Random random, Streams streams)
        {
            this.random = random;
            this.streams = streams;

            for (String name : List.of("a", "b", "c").subList(0, 2 + random.nextInt(2)))
            {
                var source = new Source(name, random, streams, this::called);
                this.sources.add(source);
                this.tell(name, source.stream(), source.items, true, false, source.toString());
            }

            int steps = 1 + random.nextInt(5);
            for (int i = 0; i < steps; i++)
                this.addStep("n" + i);

            /* The last one has a sink, and others may */
            for (Told step : this.told.reversed())
            {
                if (this.ends.isEmpty() || step == this.told.getLast() || random.nextInt(4) == 0)
                    this.ends.add(this.sink("sink of " + step.name, step));
            }
            /* Its items are only done with the run, so not over several of them */
            if (streams == Streams.END && this.told.size() % 2 == 0)
                this.ends.add(this.addedUp("all of ", this.told.get(this.told.size() / 2)));
        }

        /**
         * Everything that a step gives, added up as it comes: in the order of its stream, whatever its items waited for.
         */
        private Node addedUp(String prefix, Told step)
        {
            String name = prefix + step.name;
            this.sinks.add(new Sink(name, step.items.stream().map(Item::id).toList(), step.isAggregate));
            this.text.add(step.name + " is added up");
            if (step.stream < this.sources.size())
                this.laneOrders.add(() -> this.checkOrder(this.sources.get(step.stream), name, _ -> 0));
            return step.node.<List<Item>>accumulate(ArrayList::new, (all, item) -> {
                all.add(item);
                return all;
            }).sink(all -> all.forEach(item -> this.log.add(name + ": " + item.id)));
        }

        private void called()
        {
            if (this.callsLeft.getAndDecrement() == 0)
                this.end.run();
        }

        private void addStep(String name)
        {
            var step = this.told.get(this.random.nextInt(this.told.size()));
            var others = this.told.stream().filter(other -> other.stream != step.stream).toList();
            var other = others.get(this.random.nextInt(others.size()));
            long before = this.random.nextInt(6);
            long after = this.random.nextInt(6);
            var window = new Window.OfValues<>(seconds(before), seconds(after), other.node);
            String described = "(" + before + " s before to " + after + " s after, " + other.name + ")";

            switch (this.random.nextInt(17)) {
                case 0, 1 -> {
                    /* Each match can match in turn */
                    if (step.items.size() * other.items.size() > 1_500)
                        return;
                    var pairs = step.items.stream().flatMap(left -> other.items.stream().filter(right -> left.finds(right, before, after)).map(right -> Item.pair(left, right))).toList();
                    var node = step.node.join(window.on(Item::key, Item::key), Item::pair).setMaxParallelism(1 + this.random.nextInt(3));
                    this.derive(step);
                    this.derive(other);
                    this.tell(name, node, pairs, true, step.isAggregate || other.isAggregate, step.name + " join" + described);
                }
                case 2 -> {
                    long size = 1 + this.random.nextInt(8);
                    var windows = new TreeMap<Long, List<Item>>();
                    for (Item item : step.items)
                    {
                        long end = (Math.floorDiv(item.at, size) + 1) * size;
                        if (end > item.before)
                            windows.computeIfAbsent(end, _ -> new ArrayList<>()).add(item);
                    }
                    var node = step.node.accumulate(Window.tumbling(seconds(size)), (start, items) -> Item.window(start.getEpochSecond() + size, items));
                    this.derive(step);
                    this.tell(name, node, windows.entrySet().stream().map(entry -> Item.window(entry.getKey(), entry.getValue())).toList(), true, true, step.name + " by windows of " + size + " s");
                }
                case 3 -> {
                    int left = this.random.nextInt(4);
                    Predicate<Item> isLeftOut = item -> Math.floorMod(item.id.hashCode(), 4) == left;
                    this.tell(name, step.node.interruptIf(isLeftOut::test), step.items.stream().filter(isLeftOut.negate()).toList(), step, step.name + " but a quarter");
                }
                case 4 -> {
                    var node = step.node.stream(item -> {
                        int[] next = { 0 };
                        return () -> next[0]++ < 2 ? Next.item(item) : Next.end();
                    });
                    Accumulator<Item, Item> one = items -> {
                        /* Its item may have been left out before */
                        if (items.isEmpty())
                            throw interrupt();
                        if (items.size() != 2)
                            this.problems.add("a stream of 2 gave " + items);
                        return items.iterator().next();
                    };
                    /* Depending on where the step comes, so that a seed gives the same flow */
                    boolean isAddedUp = this.told.size() % 2 == 0;
                    FlowOut<Item> back = isAddedUp ? node.<List<Item>>accumulate(ArrayList::new, (all, item) -> {
                        all.add(item);
                        return all;
                    }).pipe(one::accumulate) : node.accumulate(one);
                    this.tell(name, back, step.items, step, step.name + " through a stream of its own" + (isAddedUp ? ", added up" : ""));
                }
                case 5 -> this.tell(name, step.node.waitFor(window), step.items, step, step.name + " waitFor" + described);
                case 6 -> {
                    String storedName = "stored " + name;
                    String afterName = "after " + name;
                    var stored = this.sink(storedName, other);
                    var held = new Told(name, step.node.waitFor(Window.after(seconds(after), stored)), step.items, step.stream, step.isAggregate);
                    this.ends.add(stored);
                    this.ends.add(this.sink(afterName, held));
                    this.tell(name, held.node, step.items, step, step.name + " waitFor(" + after + " s after, a sink of " + other.name + ")");
                    if (!step.isAggregate && !other.isAggregate)
                        this.orders.add(() -> this.checkOrder(step, afterName, other, storedName, after));
                }
                case 7 -> {
                    var node = step.node
                        .join(window.latest().on(Item::key, Item::key), (item, latest) -> {
                            this.checkLatest(item, latest, step, other, value -> item.finds(value, before, after));
                            return item;
                        })
                    ;
                    this.originsOf(step.stream).forEach(origin -> this.follow(other.stream, origin));
                    this.tell(name, node, step.items, step, step.name + " join latest" + described);
                }
                case 8 -> {
                    var node = step.node
                        .join(Window.latest(other.node), (item, latest) -> {
                            this.checkLatest(item, latest, step, other, value -> !value.isLate() && value.at <= item.at);
                            return item;
                        })
                    ;
                    this.originsOf(step.stream).forEach(origin -> this.follow(other.stream, origin));
                    this.tell(name, node, step.items, step, step.name + " join latest of all " + other.name);
                }
                case 9 -> {
                    var node = step.node
                        .join(window.all().on(Item::key, Item::key), (item, all) -> {
                            this.checkAll(item, all, step, other, value -> item.finds(value, before, after));
                            return item;
                        })
                    ;
                    this.originsOf(step.stream).forEach(origin -> this.follow(other.stream, origin));
                    this.tell(name, node, step.items, step, step.name + " join all" + described);
                }
                case 10 -> {
                    /* Those left out go on with what another step of the stream has for them, if it does */
                    var same = this.told.stream().filter(one -> one.stream == step.stream).toList();
                    var second = same.get(this.random.nextInt(same.size()));
                    Predicate<Item> isLeftOut = item -> Math.floorMod(item.id.hashCode(), 3) == 0;
                    var node = step.node.interruptIf(isLeftOut::test).or(second.node);
                    var items = same.getFirst().items.stream().filter(item -> step.items.contains(item) && !isLeftOut.test(item) || second.items.contains(item)).toList();
                    this.told.add(new Told(name, node, items, step.stream, step.isAggregate || second.isAggregate));
                    this.text.add(name + " = " + step.name + " but a third, or " + second.name);
                }
                case 11 -> {
                    /* It has no time if it was left out before: what follows skips it */
                    var fallback = new Item("fallback of " + name, 0, 0);
                    Predicate<Item> isLeftOut = item -> Math.floorMod(item.id.hashCode(), 5) == 0;
                    var node = step.node.interruptIf(isLeftOut::test).orElse(() -> fallback).interruptIf(item -> item == fallback);
                    this.tell(name, node, step.items.stream().filter(isLeftOut.negate()).toList(), step, step.name + " but a fifth, or a fallback, left out next");
                }
                case 12, 13 -> {
                    /* A quarter of the items fail and go through an error branch, in which some are interrupted and replaced by
                       another value. None of this runs for the other items */
                    int left = this.random.nextInt(4);
                    Predicate<Item> fails = item -> Math.floorMod(item.id.hashCode(), 4) == left;
                    List<FlowOut<DeadLetter<Item>>> errors = new ArrayList<>();
                    var node = step.node
                        .pipe(item -> {
                            if (fails.test(item))
                                throw new IOException("refused");
                            return item;
                        })
                        .onError(IllegalStateException.class, none -> none.sink(letter -> this.problems.add(letter + " went to a branch of another type")))
                        .onError(IOException.class, errors::add)
                    ;
                    var branch = errors.getFirst()
                        .interruptIf(letter -> letter.value().key == 0).orElse(() -> new DeadLetter<>(null, null))
                        .join(step.node, (_, item) -> {
                            if (!fails.test(item))
                                this.problems.add("the error branch of " + name + " runs for " + item + ", which didn't fail");
                            return item;
                        })
                    ;
                    this.tell(name, node, step.items.stream().filter(fails.negate()).toList(), step, step.name + " but a quarter, which fails");
                    /* Handling the failures of a stream doesn't keep this stream running, so the main flow needs a sink */
                    this.ends.add(this.sink("sink of what passes " + name, this.told.getLast()));
                    this.tell(name + "e", branch, step.items.stream().filter(fails).toList(), step, "the quarter of " + step.name + " that fails in " + name);
                }
                case 14, 15 -> {
                    /* A quarter of the items fail. Another step of the stream determines which branch handles them, if it has a value */
                    var same = this.told.stream().filter(one -> one.stream == step.stream).toList();
                    var second = same.get(this.random.nextInt(same.size()));
                    int left = this.random.nextInt(4);
                    Predicate<Item> fails = item -> Math.floorMod(item.id.hashCode(), 4) == left;
                    Predicate<Item> isTold = item -> item.key != 0 && second.items.contains(item);
                    List<FlowOut<DeadLetter<Item>>> errors = new ArrayList<>();
                    var node = step.node
                        .pipe(item -> {
                            if (fails.test(item))
                                throw new IOException("refused");
                            return item;
                        })
                        .onError(second.node, item -> item.key != 0, errors::add)
                        .onError(errors::add)
                    ;
                    boolean isAggregate = step.isAggregate || second.isAggregate;
                    this.told.add(new Told(name, node, step.items.stream().filter(fails.negate()).toList(), step.stream, isAggregate));
                    this.text.add(name + " = " + step.name + " but a quarter, which fails");
                    /* The main flow needs a sink, as above */
                    this.ends.add(this.sink("sink of what passes " + name, this.told.getLast()));
                    for (boolean is : List.of(true, false))
                    {
                        var items = step.items.stream().filter(fails).filter(item -> isTold.test(item) == is).toList();
                        this.told.add(new Told(name + (is ? "t" : "o"), errors.removeFirst().pipe(DeadLetter::value), items, step.stream, isAggregate));
                        this.text.add(name + (is ? "t = the failures of " + name + " for which " + second.name + " has a value whose key isn't 0" : "o = the other failures of " + name));
                    }
                }
                default -> {
                    var node = step.node
                        .join(window.soFar().on(Item::key, Item::key), (item, last) -> {
                            if (!item.isLate() && last.isPresent() && !item.finds(last.get(), before, after))
                                this.problems.add(item + " reads " + last.get() + " of " + other.name + ", which isn't in its window");
                            return item;
                        })
                    ;
                    this.originsOf(step.stream).forEach(origin -> this.follow(other.stream, origin));
                    this.tell(name, node, step.items, step, step.name + " join so far" + described);
                }
            }
        }

        private void tell(String name, FlowOut<Item> node, List<Item> items, Told in, String text)
        {
            this.told.add(new Told(name, node, items, in.stream, in.isAggregate));
            this.text.add(name + " = " + text);
        }

        private void tell(String name, FlowOut<Item> node, List<Item> items, boolean isStream, boolean isAggregate, String text)
        {
            this.told.add(new Told(name, node, items, this.streamCount++, isAggregate));
            this.text.add(name + " = " + text);
        }

        /**
         * The next stream is made from that one.
         */
        private void derive(Told from)
        {
            this.origins.computeIfAbsent(this.streamCount, _ -> new HashSet<>()).add(from.stream);
            this.follow(from.stream, this.streamCount);
        }

        private void follow(int stream, int follower)
        {
            this.followers.computeIfAbsent(stream, _ -> new HashSet<>()).add(follower);
        }

        private Stream<Integer> originsOf(int stream)
        {
            return this.origins.containsKey(stream) ? this.origins.get(stream).stream().flatMap(this::originsOf) : Stream.of(stream);
        }

        private boolean isFollowedBy(int stream, int other, Set<Integer> seen)
        {
            return stream == other || seen.add(stream) && this.followers.getOrDefault(stream, Set.of()).stream().anyMatch(follower -> this.isFollowedBy(follower, other, seen));
        }

        private com.noleme.flow.Sink<Item> sink(String name, Told step)
        {
            /* What is made from several items has no order of its own */
            if (step.stream < this.sources.size())
                this.laneOrders.add(() -> this.checkLanes(this.sources.get(step.stream), name));
            this.sinks.add(new Sink(name, step.items.stream().map(Item::id).toList(), step.isAggregate));
            this.text.add(name + " has a sink");
            return step.node.sink(item -> {
                if (this.writesLeft.getAndDecrement() <= 0)
                    throw new IOException("the disk is full");
                this.log.add(name + ": " + item.id);
            });
        }

        List<String> got(Sink sink)
        {
            String prefix = sink.name + ": ";
            return List.copyOf(this.log).stream().filter(line -> line.startsWith(prefix)).map(line -> line.substring(prefix.length())).toList();
        }

        /**
         * The value read is the one with the highest time in the item's window.
         */
        private void checkLatest(Item item, Optional<Item> latest, Told step, Told other, Predicate<Item> isInWindow)
        {
            if (!this.isKnown(item, step, other))
                return;
            var expected = other.items.stream().filter(isInWindow).map(Item::at).max(Long::compare);
            if (!latest.map(Item::at).equals(expected))
                this.problems.add(item + " reads " + latest + " of " + other.name + ", instead of one at " + expected);
        }

        /**
         * The values read are those in the item's window, in order of time, then as generated. The items of a stream made from
         * others may be made in any order.
         */
        private void checkAll(Item item, List<Item> all, Told step, Told other, Predicate<Item> isInWindow)
        {
            if (!all.stream().allMatch(value -> item.isLate() || isInWindow.test(value)) || Set.copyOf(all).size() < all.size())
                this.problems.add(item + " reads " + all + " of " + other.name + ", some of which aren't in its window, or twice");
            if (!this.isKnown(item, step, other))
                return;
            var expected = other.items.stream().filter(isInWindow).sorted(Comparator.comparing(Item::at)).toList();
            boolean isOrdered = other.stream < this.sources.size() || all.stream().map(Item::at).toList().equals(expected.stream().map(Item::at).toList());
            if (!(other.stream < this.sources.size() ? all.equals(expected) : isOrdered && Set.copyOf(all).equals(Set.copyOf(expected))))
                this.problems.add(item + " reads " + all + " of " + other.name + ", instead of " + expected);
        }

        /**
         * @return whether what an item reads of another stream is the same in any order, and in any run
         */
        private boolean isKnown(Item item, Told step, Told other)
        {
            if (item.isLate() || item.id.contains(FILLER) || other.isAggregate || this.streams == Streams.GO_QUIET)
                return false;
            /* Another run may miss a value whose stream waits for the item's to be done, and the other way around */
            return this.streams != Streams.RESTART || this.originsOf(step.stream).noneMatch(origin -> this.isFollowedBy(origin, other.stream, new HashSet<>()));
        }

        void checkOrders()
        {
            this.orders.forEach(Runnable::run);
        }

        void checkLanes()
        {
            this.laneOrders.forEach(Runnable::run);
        }

        /**
         * The items of a lane get to a sink in the order they were generated.
         */
        private void checkLanes(Source source, String sink)
        {
            if (source.lanes != Lanes.NONE)
                this.checkOrder(source, sink, item -> source.lanes == Lanes.ONE ? 0 : item.key);
        }

        /**
         * @param lane tells which items come one after the other
         */
        private void checkOrder(Source source, String sink, ToIntFunction<Item> lane)
        {
            String prefix = sink + ": ";
            var ids = List.copyOf(this.log).stream().filter(line -> line.startsWith(prefix)).map(line -> line.substring(prefix.length())).toList();
            var last = new HashMap<Integer, Integer>();
            for (String id : ids)
            {
                int index = IntStream.range(0, source.items.size()).filter(i -> source.items.get(i).id.equals(id)).findFirst().orElse(Integer.MAX_VALUE);
                if (index == Integer.MAX_VALUE)
                    continue;
                int before = Optional.ofNullable(last.put(lane.applyAsInt(source.items.get(index)), index)).orElse(-1);
                if (before > index)
                    this.problems.add(sink + " gets " + id + " after " + source.items.get(before).id + ", which has the same lane");
            }
        }

        private void checkOrder(Told step, String afterName, Told other, String storedName, long distance)
        {
            var log = List.copyOf(this.log);
            for (Item item : step.items)
            {
                int at = log.indexOf(afterName + ": " + item.id);
                for (Item before : other.items)
                {
                    if (at >= 0 && !before.isLate() && before.at <= item.at + distance && log.indexOf(storedName + ": " + before.id) > at)
                        this.problems.add(item + " doesn't wait for " + before + " to be stored");
                }
            }
        }
    }

    /**
     * Stops providing items once the run has to end.
     */
    private static final class Reading implements Generator<Item>, Endable
    {
        private final Generator<Item> items;
        private final Runnable called;
        private boolean isEnding;

        Reading(Generator<Item> items, Runnable called)
        {
            this.items = items;
            this.called = called;
        }

        @Override
        public void end()
        {
            this.isEnding = true;
        }

        @Override
        public Next<Item> next() throws Exception
        {
            if (this.isEnding)
                return Next.stop();
            this.called.run();
            return this.items.next();
        }
    }

    /**
     * A stream of random items, more or less in order.
     */
    private static final class Source
    {
        private final String name;
        private final Random random;
        private final Streams streams;
        /* Runs each time the generator is called */
        private final Runnable called;
        private final List<Item> items = new ArrayList<>();
        private final long lateness;
        private final int parallelism;
        private final Lanes lanes;
        private final boolean hasSignal;
        private final boolean isMixed;
        private boolean mayBeLeft;
        private boolean isEndless;

        /* Of the run */
        private int from;
        private int stopsAt;
        private boolean stops;
        /* After how many calls its signal comes, or -1 */
        private int signalAfter = -1;
        private int skips;
        private volatile int read;

        /* How many times each item was done */
        private final Map<Integer, Integer> done = new ConcurrentHashMap<>();

        Source(String name, Random random, Streams streams, Runnable called)
        {
            this.name = name;
            this.random = new Random(random.nextLong());
            this.streams = streams;
            this.called = called;
            this.lateness = random.nextInt(3);
            this.parallelism = 1 + random.nextInt(3);
            this.hasSignal = streams == Streams.RESTART && random.nextBoolean();

            int count = random.nextInt(12);
            long at = random.nextInt(12);
            long watermark = Long.MIN_VALUE;
            /* A run that starts later has other late items: what they give isn't defined */
            boolean hasLateItems = streams == Streams.END && random.nextBoolean();
            for (int i = 0; i < count; i++)
            {
                at += random.nextInt(5);
                var item = new Item(name + i, random.nextInt(2), at - random.nextInt((int) this.lateness + 1 + (hasLateItems ? 5 : 0)), watermark);
                this.items.add(item);
                watermark = Math.max(watermark, item.at - this.lateness);
            }
            /* Some of what the generator yields never has a time */
            this.isMixed = random.nextInt(3) == 0;
            if (streams == Streams.END_OR_STOP)
            {
                this.stops = random.nextBoolean();
                /* Each with a key of its own */
                for (int i = 0; i < 9; i++)
                    this.items.add(new Item(FILLER + name + i, 1_000 + 10 * name.charAt(0) + i, 1_000 + 100L * i, watermark));
            }
            this.stopsAt = this.items.size();
            this.lanes = Lanes.values()[random.nextInt(Lanes.values().length)];
        }

        FlowOut<Item> stream()
        {
            var stream = Flow.stream(() -> new Reading(this.open(), this.called)).setMaxParallelism(this.parallelism).name(this.name);
            switch (this.lanes) {
                case NONE -> {}
                case ONE -> stream.setMaxParallelism(this.parallelism, _ -> "one");
                case BY_KEY -> stream.setMaxParallelism(this.parallelism, Item::key);
            }
            if (this.hasSignal)
                stream.until(Flow.stream(this::signal), _ -> true);
            var watermarks = Watermarks.bounded(seconds(this.lateness));
            return stream.interruptIf(item -> item.id.equals(NOISE)).timed(Item::time, this.streams == Streams.GO_QUIET ? watermarks.idleAfter(Duration.ofNanos(100_000)) : watermarks);
        }

        private Generator<Item> open()
        {
            int[] next = { this.from };
            return () -> {
                if (this.streams == Streams.GO_QUIET && this.skips-- > 0)
                {
                    Thread.sleep(Duration.ofNanos(50_000));
                    return this.nothing();
                }
                if (this.random.nextInt(4) == 0)
                {
                    this.skips = 4;
                    return this.nothing();
                }
                int index = next[0];
                if (index >= this.stopsAt && this.isEndless)
                    return Next.item(new Item(FILLER + this.name + index, 1_000_000 * this.name.charAt(0) + index, 2_000 + 100L * next[0]++));
                if (index == this.stopsAt)
                {
                    if (this.stops)
                        throw interrupt();
                    return Next.end();
                }
                this.read = ++next[0];
                return Next.item(this.items.get(index)).onDone(() -> this.done.merge(index, 1, Integer::sum));
            };
        }

        private Next<Item> nothing()
        {
            return this.isMixed && this.random.nextBoolean() ? Next.item(new Item(NOISE, 0, 0)) : Next.skip();
        }

        private Generator<Boolean> signal()
        {
            int[] calls = { 0 };
            return () -> {
                if (this.signalAfter < 0)
                    return Next.end();
                return calls[0]++ < this.signalAfter ? Next.skip() : Next.item(true);
            };
        }

        /**
         * Goes back to the first item that isn't done, and picks where the next run stops: no earlier than the last one, and
         * at the end if it's the last.
         */
        void restart(Random random, boolean isLast)
        {
            this.from = 0;
            while (this.done.containsKey(this.from))
                this.from++;
            this.done.keySet().removeIf(index -> index > this.from);
            this.read = this.from;

            int size = this.items.size();
            this.stops = !isLast;
            this.stopsAt = isLast ? size : Math.max(this.stopsAt == size ? 0 : this.stopsAt, this.from + random.nextInt(size - this.from + 1));
            this.signalAfter = !isLast && this.hasSignal && random.nextBoolean() ? random.nextInt(30) : -1;
            /* A signal may also find a stream that has ended */
            if (this.signalAfter >= 0 && random.nextBoolean())
            {
                this.stops = false;
                this.stopsAt = size;
            }
        }

        @Override
        public String toString()
        {
            return Arrays.toString(this.items.stream().map(item -> item.id + "@" + item.at + "#" + item.key + (item.isLate() ? " late" : "")).toArray())
                + ", " + this.lateness + " s late at most, " + this.parallelism + " at once, lanes: " + this.lanes + (this.isEndless ? ", then goes on" : this.stops ? ", then stops" : "") + (this.hasSignal ? ", with a signal" : "");
        }
    }
}
