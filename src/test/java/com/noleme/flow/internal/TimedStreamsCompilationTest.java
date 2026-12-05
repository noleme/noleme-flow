package com.noleme.flow.internal;

import com.noleme.flow.Concurrency;
import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Latest;
import com.noleme.flow.Pipe;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.node.Node;
import com.noleme.flow.stream.StreamGenerator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BinaryOperator;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * What the compiler makes of a stream's time, and of the windows that need one. Streams are named after their generator,
 * and a timed one's {@code timed(…)} is named {@code a@} for the stream {@code a}.
 */
class TimedStreamsCompilationTest
{
    private static final Duration DISTANCE = Duration.ofMinutes(10);
    private static final Watermarks WATERMARKS = Watermarks.bounded(Duration.ofSeconds(30)).idleAfter(Duration.ofMinutes(1));

    @Test
    void testATimedStream() throws Exception
    {
        var flow = compile(timed("a").pipe(i -> i).name("next"));

        Assertions.assertEquals(List.of("[a,a@,next]"), units(flow));
        Assertions.assertEquals(Map.of(id(flow, "a"), id(flow, "a@")), flow.times());
        var time = Assertions.assertInstanceOf(Step.ItemTime.class, flow.steps().get(id(flow, "a@")));
        Assertions.assertEquals(WATERMARKS, time.watermarks());
        Assertions.assertEquals(id(flow, "a"), time.input());
        Assertions.assertEquals(Instant.ofEpochSecond(3), time.actor().transform(3));
    }

    /* The join starts a stream, after the two it reads, and each side has a step that tells its keys */
    @Test
    void testAWindowJoin() throws Exception
    {
        var a = timed("a");
        var b = timed("b");
        var joined = a.join(window(b), (x, y) -> x + "-" + y).setMaxParallelism(3).name("joined");
        joined.pipe(s -> s).name("next");

        for (Node start : List.of(a, b, joined))
        {
            var flow = compile(start);

            Assertions.assertEquals(Set.of("[a,a@,joined/key]", "[b,b@,joined/other key]", "[joined,next]"), group(flow));
            Assertions.assertEquals("joined", name(segments(flow).getLast().generator()), "a stream comes after those it is made from");

            var match = Assertions.assertInstanceOf(Step.Match.class, flow.steps().get(id(flow, "joined")));
            Assertions.assertEquals(new Step.Side(id(flow, "a@"), id(flow, "joined/key")), match.left());
            Assertions.assertEquals(new Step.Side(id(flow, "b@"), id(flow, "joined/other key")), match.right());
            Assertions.assertEquals(DISTANCE, match.distance());
            Assertions.assertEquals(3, match.maxParallelism());
            Assertions.assertEquals("1-2", match.actor().transform(1, 2));
            Assertions.assertEquals("left 1", key(flow, match.left()).transform(1));
            Assertions.assertEquals("right 1", key(flow, match.right()).transform(1));

            Assertions.assertEquals(Set.of(
                new Requirement.Matched(id(flow, "a@"), id(flow, "a")),
                new Requirement.Matched(id(flow, "joined/key"), id(flow, "a")),
                new Requirement.Matched(id(flow, "b@"), id(flow, "b")),
                new Requirement.Matched(id(flow, "joined/other key"), id(flow, "b"))
            ), Set.copyOf(flow.requirements().get(id(flow, "joined"))));
            Assertions.assertEquals(List.of(new Requirement.SameScope(id(flow, "b@"))), flow.requirements().get(id(flow, "joined/other key")));
            Assertions.assertEquals(List.of(id(flow, "joined")), flow.dependents().get(id(flow, "joined/key")));
            Assertions.assertTrue(flow.dependents().get(id(flow, "a@")).contains(id(flow, "joined/key")));

            /* How many matches take a value isn't known: only its key's step is counted */
            Assertions.assertEquals(1, flow.consumersOf(id(flow, "a@")));
            Assertions.assertEquals(id(flow, "joined"), flow.generatorOf(id(flow, "joined")).orElseThrow());
            Assertions.assertEquals(id(flow, "joined"), flow.generatorOf(id(flow, "next")).orElseThrow());
        }
    }

    /* A join that reads the latest value runs in its own stream, and only waits for its own key */
    @Test
    void testTheLatestValueOfAWindow() throws Exception
    {
        var joined = timed("a").join(Latest.of(window(timed("b"))), (x, latest) -> x + latest.orElse(0)).name("joined");
        var flow = compile(joined.sink(_ -> {}));

        Assertions.assertEquals(2, segments(flow).size());
        var step = Assertions.assertInstanceOf(Step.CombineLatestWithin.class, flow.steps().get(id(flow, "joined")));
        Assertions.assertEquals(new Step.Side(id(flow, "a@"), id(flow, "joined/key")), step.input());
        Assertions.assertEquals(new Step.Side(id(flow, "b@"), id(flow, "joined/other key")), step.latest());
        Assertions.assertEquals(DISTANCE, step.distance());
        Assertions.assertEquals("left 1", key(flow, step.input()).transform(1));
        Assertions.assertEquals("right 1", key(flow, step.latest()).transform(1));
        Assertions.assertEquals(
            List.of(new Requirement.SameScope(id(flow, "a@")), new Requirement.SameScope(id(flow, "joined/key"))),
            flow.requirements().get(id(flow, "joined"))
        );
        Assertions.assertEquals(List.of(), flow.dependents().get(id(flow, "joined/other key")));
        Assertions.assertEquals(2, flow.consumersOf(id(flow, "a@")));
        Assertions.assertEquals(Map.of(id(flow, "b"), List.of(id(flow, "a"))), flow.serves());
    }

    /* A window accumulation starts a stream, which can be accumulated as a whole, once per run */
    @Test
    void testAWindowAccumulation() throws Exception
    {
        var hourly = timed("a").accumulate(Window.tumbling(Duration.ofHours(1)), (start, items) -> start + " " + items).name("hourly");
        var flow = compile(hourly.accumulate().name("all").collect());

        Assertions.assertEquals(List.of("[a,a@]", "[hourly]"), segments(flow).stream().map(TimedStreamsCompilationTest::name).toList());
        Assertions.assertInstanceOf(Unit.Group.class, flow.order().getFirst());
        var step = Assertions.assertInstanceOf(Step.AccumulateWindow.class, flow.steps().get(id(flow, "hourly")));
        Assertions.assertEquals(Duration.ofHours(1), step.size());
        Assertions.assertEquals("1970-01-01T00:00:00Z [1]", step.actor().transform(Instant.EPOCH, List.of(1)));
        Assertions.assertEquals(List.of(new Requirement.WindowClosed(id(flow, "a@"), id(flow, "a"))), flow.requirements().get(id(flow, "hourly")));
        Assertions.assertEquals(List.of(new Requirement.StreamClosed(id(flow, "hourly"), id(flow, "hourly"))), flow.requirements().get(id(flow, "all")));
        Assertions.assertTrue(flow.generatorOf(id(flow, "all")).isEmpty());
        Assertions.assertEquals(Map.of(), flow.serves());
    }

    @Test
    void testWaitingForAnotherStream() throws Exception
    {
        var b = timed("b").pipe(i -> i).name("saved");
        var sink = b.sink(_ -> {});
        sink.name("sink");
        var a = timed("a");
        a.waitFor(Window.within(DISTANCE, sink)).name("after sink");
        a.waitFor(Window.within(DISTANCE, b)).name("after pipe");
        a.waitFor(sink, b).name("after both");
        var flow = compile(a);

        Assertions.assertEquals(2, segments(flow).size());
        var stream = id(flow, "b");
        Assertions.assertEquals(List.of(new Requirement.SameScope(id(flow, "a@")), new Requirement.Passed(id(flow, "sink"), stream, DISTANCE)), flow.requirements().get(id(flow, "after sink")));
        Assertions.assertEquals(List.of(new Requirement.SameScope(id(flow, "a@")), new Requirement.Passed(id(flow, "saved"), stream, DISTANCE)), flow.requirements().get(id(flow, "after pipe")));
        Assertions.assertEquals(List.of(
            new Requirement.SameScope(id(flow, "a@")),
            new Requirement.Passed(id(flow, "sink"), stream, Duration.ZERO),
            new Requirement.Passed(id(flow, "saved"), stream, Duration.ZERO)
        ), flow.requirements().get(id(flow, "after both")));
        Assertions.assertInstanceOf(Step.Transform.class, flow.steps().get(id(flow, "after sink")));

        /* Within one item, a wait is what it is without a time */
        var within = timed("c");
        var other = within.pipe(i -> i).name("other");
        within.waitFor(other).name("waits");
        var alone = compile(within);
        Assertions.assertEquals(List.of(new Requirement.SameScope(id(alone, "c@")), new Requirement.SameScope(id(alone, "other"))), alone.requirements().get(id(alone, "waits")));
    }

    /* Three topics: a window join, the latest cancel, and what stops it all. The other two streams end with the first */
    @Test
    void testTheSamplePipeline() throws Exception
    {
        Supplier<Node> build = () -> {
            var control = timed("control");
            var labels = timed("labels");
            return generated("events").until(control, i -> i == 0)
                .timed(TimedStreamsCompilationTest::time, WATERMARKS).name("events@")
                .join(window(labels), Integer::sum).name("labelled")
                .join(Latest.of(window(control.pipe(i -> i).name("cancels"))), (x, _) -> x)
                .sink(_ -> {});
        };
        var flow = compile(build.get());

        Assertions.assertEquals(1, flow.order().size());
        Assertions.assertEquals(Set.of("events", "labels", "labelled", "control"), generators(flow));
        Assertions.assertEquals(Set.of("events", "labels", "control"), flow.times().keySet().stream().map(TimedStreamsCompilationTest::name).collect(Collectors.toSet()));
        Assertions.assertEquals(Map.of("control", Set.of("events", "labelled"), "labels", Set.of("events")), serves(flow));

        var order = units(flow);
        var fingerprint = flow.fingerprint();
        for (int i = 0; i < 20; i++)
        {
            var again = compile(build.get());
            Assertions.assertEquals(order, units(again));
            Assertions.assertEquals(fingerprint, again.fingerprint());
        }
    }

    /* A stream that another one is made from lives as long as what the other one serves */
    @Test
    void testStreamsThatOnlyFeedASideOnlyStreamAreSideOnly()
    {
        Supplier<FlowOut<Integer>> hourly = () -> timed("rates").accumulate(Window.tumbling(DISTANCE), (_, items) -> items.size()).name("hourly");

        var flow = compile(timed("a").join(Latest.of(hourly.get()), (i, _) -> i).sink(_ -> {}));
        Assertions.assertEquals(Map.of("rates", Set.of("a"), "hourly", Set.of("a")), serves(flow));

        /* With a use of its own, neither ends early */
        var used = hourly.get();
        used.sink(_ -> {});
        Assertions.assertEquals(Map.of(), serves(compile(timed("a").join(Latest.of(used), (i, _) -> i).sink(_ -> {}))));

        /* Through a join: both of its sides end with what reads it, and the right one with the left one too */
        var joined = timed("left").join(window(timed("right")), Integer::sum).name("joined");
        Assertions.assertEquals(
            Map.of("joined", Set.of("a"), "left", Set.of("a"), "right", Set.of("left")),
            serves(compile(timed("a").join(window(joined), Integer::sum).name("all").sink(_ -> {})))
        );
    }

    /* Matches end after the stream that joins, so it can't wait for them to end. The one it joins with can, and has to */
    @Test
    void testAStreamDoesntServeWhatEndsAfterIt()
    {
        var labels = timed("labels");
        var joined = timed("events").join(window(labels), Integer::sum).name("joined");
        var flow = compile(joined.waitFor(Window.within(DISTANCE, labels)).sink(_ -> {}));
        Assertions.assertEquals(Map.of("labels", Set.of("events", "joined")), serves(flow));

        /* The first match ends the stream that joins */
        var events = generated("events");
        var first = events.timed(TimedStreamsCompilationTest::time, WATERMARKS).join(window(timed("labels")), Integer::sum).name("joined");
        events.until(first, _ -> true);
        Assertions.assertEquals(Map.of("joined", Set.of("events"), "labels", Set.of("events")), serves(compile(first)));

        /* Two steps away: days are made from hours, which are made from the rates they are compared with */
        var rates = timed("rates");
        var daily = rates
            .accumulate(Window.tumbling(DISTANCE), (_, items) -> items.size()).name("hourly")
            .accumulate(Window.tumbling(DISTANCE.multipliedBy(24)), (_, items) -> items.size()).name("daily")
            .join(Latest.of(rates), (i, _) -> i);
        Assertions.assertEquals(
            Map.of("rates", Set.of("a"), "hourly", Set.of("a"), "daily", Set.of("a")),
            serves(compile(timed("a").join(Latest.of(daily), (i, _) -> i).sink(_ -> {})))
        );
    }

    /* A wait relates two streams, with a window or without */
    @Test
    void testAStreamThatIsOnlyWaitedForServesTheOther()
    {
        for (var wait : List.<BinaryOperator<FlowOut<Integer>>>of((a, b) -> a.waitFor(b), (a, b) -> a.waitFor(Window.within(DISTANCE, b))))
        {
            var flow = compile(wait.apply(timed("a"), timed("b")).sink(_ -> {}));

            Assertions.assertEquals(2, group(flow).size());
            Assertions.assertEquals(Map.of("b", Set.of("a")), serves(flow));
        }
    }

    @Test
    void testStreamsThatOnlyServeEachOtherAreRejected()
    {
        /* events only makes matches, which only labels reads, and labels only serves events */
        assertRejected("None of the streams", () -> {
            var events = generated("events");
            var labels = timed("labels");
            var joined = events.timed(TimedStreamsCompilationTest::time, WATERMARKS).join(window(labels), Integer::sum);
            events.until(labels.join(Latest.of(joined), (i, _) -> i), i -> i == 0);
            return joined;
        });
    }

    /* A derived stream is a stream like another: it nests, and closes */
    @Test
    void testStreamsWithinADerivedStream()
    {
        var size = timed("a").join(window(timed("b")), Integer::sum).name("joined")
            .stream(i -> new IterableGenerator<>(List.of(i))).name("inner")
            .accumulate().name("size");
        size.pipe(items -> items.size()).name("in a match").accumulate().name("all");
        var flow = compile(size);

        Assertions.assertEquals(id(flow, "joined"), flow.enclosingOf(id(flow, "inner")).orElseThrow());
        Assertions.assertEquals(id(flow, "joined"), flow.generatorOf(id(flow, "in a match")).orElseThrow());
        Assertions.assertTrue(flow.generatorOf(id(flow, "all")).isEmpty());
        /* It knows its items' times, and can be in a window itself */
        Assertions.assertDoesNotThrow(() -> compile(size.pipe(items -> items.size()).join(window(timed("c")), Integer::sum)));
    }

    @Test
    void testWindowsNeedATimeOnBothSides()
    {
        assertRejected("generated has no time", () -> generated("generated").join(window(timed("b")), Integer::sum));
        assertRejected("generated has no time", () -> timed("a").join(window(generated("generated")), Integer::sum));
        assertRejected("generated has no time", () -> generated("generated").join(Latest.of(window(timed("b"))), (i, _) -> i));
        assertRejected("generated has no time", () -> timed("a").join(Latest.of(window(generated("generated"))), (i, _) -> i));
        assertRejected("generated has no time", () -> generated("generated").accumulate(Window.tumbling(DISTANCE), (_, items) -> items));
        assertRejected("generated has no time", () -> generated("generated").waitFor(Window.within(DISTANCE, timed("b"))));
        assertRejected("generated has no time", () -> timed("a").waitFor(Window.within(DISTANCE, generated("generated"))));
        assertRejected("give both streams a time", () -> timed("a").waitFor(generated("generated")));
        assertRejected("give both streams a time", () -> generated("generated").waitFor(timed("b")));

        /* A time isn't known before timed(…), nor beside it */
        assertRejected("before has no time", () -> {
            var before = generated("a").pipe(i -> i).name("before");
            before.timed(TimedStreamsCompilationTest::time, WATERMARKS);
            return before.join(window(timed("b")), Integer::sum);
        });
        assertRejected("has no time", () -> {
            var gen = generated("a");
            gen.timed(TimedStreamsCompilationTest::time, WATERMARKS);
            return gen.pipe(i -> i).join(window(timed("b")), Integer::sum);
        });
        /* A step that joins a branch that knows it does */
        var gen = generated("a");
        var beside = gen.pipe(i -> i).join(gen.timed(TimedStreamsCompilationTest::time, WATERMARKS), Integer::sum);
        Assertions.assertDoesNotThrow(() -> compile(beside.join(window(timed("b")), Integer::sum)));
    }

    @Test
    void testWindowsRelateTwoStreamsStartedOncePerRun()
    {
        FlowOut<Integer> single = Flow.from(() -> 1).name("single");
        assertRejected("single doesn't run in a stream", () -> single.join(window(timed("b")), Integer::sum));
        assertRejected("single doesn't run in a stream", () -> timed("a").join(window(single), Integer::sum));
        assertRejected("single doesn't run in a stream", () -> single.join(Latest.of(window(timed("b"))), (i, _) -> i));
        assertRejected("single doesn't run in a stream", () -> single.accumulate(Window.tumbling(DISTANCE), (_, items) -> items));
        assertRejected("single doesn't run in a stream", () -> timed("a").waitFor(Window.within(DISTANCE, single)));

        assertRejected("inner runs in a stream started from the items of another", () -> timed("a").join(window(nested(timed("b"))), Integer::sum));
        assertRejected("inner runs in a stream started from the items of another", () -> nested(timed("a")).join(window(timed("b")), Integer::sum));
        assertRejected("inner runs in a stream started from the items of another", () -> nested(timed("a")).accumulate(Window.tumbling(DISTANCE), (_, items) -> items));
        assertRejected("inner runs in a stream started from the items of another", () -> nested(timed("a")).waitFor(Window.within(DISTANCE, timed("b"))));

        for (var relation : List.<Function<FlowOut<Integer>, Node>>of(
            a -> a.pipe(i -> i).join(window(a), Integer::sum),
            a -> a.pipe(i -> i).join(Latest.of(window(a)), (i, _) -> i),
            a -> a.waitFor(Window.within(DISTANCE, a)),
            a -> a.waitFor(Window.within(DISTANCE, a.sink(_ -> {})))
        ))
            assertRejected("runs in the same stream", () -> relation.apply(timed("a")));

        assertRejected("accumulate it first", () -> timed("a").join(window(timed("b")), Integer::sum).collect());
    }

    @Test
    void testAStreamIsTimedOnce()
    {
        assertRejected("already has one from a@", () -> timed("a").timed(TimedStreamsCompilationTest::time, WATERMARKS));
        assertRejected("takes its times from the streams it is made from", () -> timed("a").join(window(timed("b")), Integer::sum).timed(TimedStreamsCompilationTest::time, WATERMARKS));
        assertRejected("doesn't run in a stream", () -> Flow.from(() -> 1).timed(TimedStreamsCompilationTest::time, WATERMARKS));
        assertRejected("started from the items of another", () -> nested(generated("a")).timed(TimedStreamsCompilationTest::time, WATERMARKS));
    }

    /* What needs a related stream to close can't be needed by the group */
    @Test
    void testAGroupThatNeedsItselfIsRejected()
    {
        assertRejected("circular", () -> {
            var labels = timed("labels");
            return timed("events").join(labels.accumulate(), (i, _) -> i).join(window(labels), Integer::sum);
        });
    }

    /* Neither runtime runs these flows: they say so when the flow is created, not as it runs */
    @Test
    void testTheRuntimesRejectTimedStreams()
    {
        Node node = timed("a").sink(_ -> {});

        Assertions.assertThrows(CompilationException.class, () -> Flow.createPipeline(node));
        Assertions.assertThrows(CompilationException.class, () -> Flow.createParallel(Concurrency.of(2), node));
    }

    /* A stream of integers, whose times are as many seconds */
    private static Pipe<Integer, Integer> timed(String name)
    {
        return generated(name).timed(TimedStreamsCompilationTest::time, WATERMARKS).name(name + "@");
    }

    private static StreamGenerator<?, Integer> generated(String name)
    {
        return Flow.<Integer>stream(() -> new IterableGenerator<>(List.of(1, 2))).name(name);
    }

    private static FlowOut<Integer> nested(FlowOut<Integer> outer)
    {
        return outer.stream(i -> new IterableGenerator<>(List.of(i))).name("inner");
    }

    private static Instant time(int seconds)
    {
        return Instant.ofEpochSecond(seconds);
    }

    private static Window.Keyed<Integer, Integer> window(FlowOut<Integer> other)
    {
        return Window.within(DISTANCE, other).on(i -> "left " + i, i -> "right " + i);
    }

    private static CompiledFlow compile(Node node)
    {
        return Compiler.compile(List.of(node));
    }

    private static void assertRejected(String message, Supplier<Node> graph)
    {
        Node node = graph.get();
        var thrown = Assertions.assertThrows(CompilationException.class, () -> compile(node));
        /* Without the generated part of the ids */
        Assertions.assertTrue(thrown.getMessage().replaceAll("#[0-9a-f-]{36}", "").contains(message), thrown.getMessage());
    }

    private static Transformer<Object, Object> key(CompiledFlow flow, Step.Side side)
    {
        var step = Assertions.assertInstanceOf(Step.ItemKey.class, flow.steps().get(side.key()));
        Assertions.assertEquals(side.value(), step.input());
        return step.actor();
    }

    private static Map<String, Set<String>> serves(CompiledFlow flow)
    {
        return flow.serves().entrySet().stream().collect(Collectors.toMap(
            entry -> name(entry.getKey()),
            entry -> entry.getValue().stream().map(TimedStreamsCompilationTest::name).collect(Collectors.toSet())
        ));
    }

    private static List<Unit.Segment> segments(CompiledFlow flow)
    {
        return Unit.segments(flow.order()).toList();
    }

    private static Set<String> generators(CompiledFlow flow)
    {
        return segments(flow).stream().map(segment -> name(segment.generator())).collect(Collectors.toSet());
    }

    private static Set<String> group(CompiledFlow flow)
    {
        var group = Assertions.assertInstanceOf(Unit.Group.class, flow.order().getFirst());
        return group.segments().stream().map(TimedStreamsCompilationTest::name).collect(Collectors.toSet());
    }

    private static List<String> units(CompiledFlow flow)
    {
        return new ArrayList<>(flow.order().stream().map(TimedStreamsCompilationTest::name).toList());
    }

    private static String name(Unit unit)
    {
        return switch (unit) {
            case Unit.Single(var step) -> name(step);
            case Unit.Segment(var generator, var units) -> Stream.concat(Stream.of(name(generator)), units.stream().map(TimedStreamsCompilationTest::name)).collect(Collectors.joining(",", "[", "]"));
            case Unit.Group(var segments) -> segments.stream().map(TimedStreamsCompilationTest::name).collect(Collectors.joining(",", "{", "}"));
        };
    }

    private static String name(NodeId id)
    {
        return id.name().orElse("?");
    }

    private static NodeId id(CompiledFlow flow, String name)
    {
        return flow.steps().keySet().stream().filter(id -> name(id).equals(name)).findFirst().orElseThrow();
    }
}
