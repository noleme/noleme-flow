package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowAssertion;
import com.noleme.flow.actor.accumulator.Accumulator;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;

/**
 * Streams started from stream items, to any depth, on every runtime, at stream parallelism 1 and 4 on every level. An
 * accumulation closes the innermost stream, once per enclosing item, and receives its items in generation order.
 */
class CascadeContractTest
{
    static Stream<Arguments> runtimes()
    {
        return Stream.of(Runtimes.values()).flatMap(runtime -> Stream.of(Arguments.of(runtime, 1), Arguments.of(runtime, 4)));
    }

    /* From the 2021 tests (feature/cascading-streams), without their asStream() and asFlow() casts */
    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testStreamOfStreams(Runtimes runtime, int parallelism) throws Exception
    {
        var assertion = new FlowAssertion();
        var flow = Flow.from(() -> List.of(List.of(1, 2, 3), List.of(4, 5, 6)))
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .pipe(i -> i + 1)
            .sink(_ -> assertion.activate())
        ;

        runtime.run(flow);

        Assertions.assertEquals(6, assertion.getActivationCount());
    }

    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testInnerAccumulation(Runtimes runtime, int parallelism) throws Exception
    {
        var assertion = new FlowAssertion();
        var flow = Flow.from(() -> List.of(List.of(1, 2, 3), List.of(4, 5, 6)))
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .driftSink(_ -> assertion.activate()) /* 2 */
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .pipe(i -> i + 1)
            .driftSink(_ -> assertion.activate()) /* 3 + 3 */
            .accumulate()
            .driftSink(_ -> assertion.activate()) /* 2 */
        ;

        runtime.run(flow);

        Assertions.assertEquals(10, assertion.getActivationCount());
    }

    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testDoubleAccumulation(Runtimes runtime, int parallelism) throws Exception
    {
        var assertion = new FlowAssertion();
        var flow = Flow.from(() -> List.of(List.of(1, 2, 3), List.of(4, 5, 6)))
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .driftSink(_ -> assertion.activate()) /* 2 */
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .pipe(i -> i + 1)
            .driftSink(_ -> assertion.activate()) /* 3 + 3 */
            .accumulate(List::copyOf).name("inner-accumulator")
            .driftSink(_ -> assertion.activate()) /* 2 */
            .accumulate(List::copyOf).name("outer-accumulator")
            .driftSink(_ -> assertion.activate()) /* 1 */
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(11, assertion.getActivationCount());
        Assertions.assertEquals(List.of(List.of(2, 3, 4), List.of(5, 6, 7)), output.get(flow));
    }

    /* Directories, then files, then lines: empty levels still accumulate, into a sum of 0 */
    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testThreeLevels(Runtimes runtime, int parallelism) throws Exception
    {
        List<List<List<String>>> tree = List.of(
            List.of(List.of("a", "bb"), List.of("ccc")),
            List.of(),
            List.of(List.of(), List.of("dddd", "e", "ff"))
        );
        var perDirectory = Flow.from(() -> tree)
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .pipe(String::length)
            .accumulate(sum()).name("per-file")
            .accumulate(sum()).name("per-directory")
            .accumulate(List::copyOf)
            .collect()
        ;

        var output = runtime.run(perDirectory);

        Assertions.assertEquals(List.of(6, 0, 7), output.get(perDirectory));
    }

    /* Outer accumulations receive the inner results in the outer generation order, whatever the parallelism */
    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testGenerationOrderAcrossLevels(Runtimes runtime, int parallelism) throws Exception
    {
        List<List<Integer>> lists = new ArrayList<>();
        for (int i = 0; i < 20; i++)
            lists.add(List.of(i * 3, i * 3 + 1, i * 3 + 2));
        var flow = Flow.from(() -> lists)
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .pipe(CascadeContractTest::jitter)
            .accumulate(List::copyOf)
            .accumulate(List::copyOf)
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(lists, output.get(flow));
    }

    /* Two branches of the same item rejoin within that item */
    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testJoinWithinAnItem(Runtimes runtime, int parallelism) throws Exception
    {
        var items = Flow.from(() -> List.of(1, 2, 3)).stream(IterableGenerator::new).setMaxParallelism(parallelism);
        var joined = items.pipe(i -> i * 10)
            .join(items.pipe(i -> i + 1), Integer::sum)
            .accumulate(List::copyOf)
            .collect()
        ;

        var output = runtime.run(joined);

        Assertions.assertEquals(List.of(12, 23, 34), output.get(joined));
    }

    /* An inner item joins a value of its enclosing item, and a value computed once per run */
    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testJoinWithEnclosingScopes(Runtimes runtime, int parallelism) throws Exception
    {
        var offset = Flow.from(() -> 100);
        var outer = Flow.from(() -> List.of(List.of(1, 2), List.of(3))).stream(IterableGenerator::new).setMaxParallelism(parallelism);
        var sizes = outer.pipe(List::size);
        var flow = outer.stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .join(sizes, (value, size) -> value * size)
            .join(offset, Integer::sum)
            .accumulate(List::copyOf)
            .accumulate(List::copyOf)
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(List.of(List.of(102, 104), List.of(103)), output.get(flow));
    }

    /* A join called on the enclosing side runs in the inner scope */
    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testJoinFromTheEnclosingSide(Runtimes runtime, int parallelism) throws Exception
    {
        var items = Flow.from(() -> List.of(1, 2)).stream(IterableGenerator::new).setMaxParallelism(parallelism);
        var flow = Flow.from(() -> 10)
            .join(items, Integer::sum)
            .accumulate(List::copyOf)
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(List.of(11, 12), output.get(flow));
    }

    /* An interruption blocks the rest of its own item only: the enclosing item goes on */
    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testInterruptionInAnInnerItem(Runtimes runtime, int parallelism) throws Exception
    {
        var flow = Flow.from(() -> List.of(List.of(1, 2, 3, 4), List.of(5, 7)))
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .interruptIf(i -> i % 2 == 1)
            .accumulate(List::copyOf)
            .accumulate(List::copyOf)
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(List.of(List.of(2, 4), List.of()), output.get(flow));
    }

    /* A value of the enclosing item that is interrupted blocks every inner item that takes it, in that enclosing item only */
    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testInterruptedEnclosingValueBlocksItsInnerItems(Runtimes runtime, int parallelism) throws Exception
    {
        var outer = Flow.from(() -> List.of(List.of(1, 2), List.of(3, 4), List.of(5, 6))).stream(IterableGenerator::new).setMaxParallelism(parallelism);
        var factor = outer.pipe(List::getFirst).interruptIf(first -> first == 3);
        var flow = outer.stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .join(factor, (value, first) -> value * first)
            .accumulate(List::copyOf)
            .accumulate(List::copyOf)
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(List.of(List.of(1, 2), List.of(), List.of(25, 30)), output.get(flow));
    }

    /* An inner stream whose generator's input is interrupted doesn't start: its accumulator receives nothing */
    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testInnerStreamWithAnInterruptedInputDoesNotStart(Runtimes runtime, int parallelism) throws Exception
    {
        var flow = Flow.from(() -> List.of(List.of(1), List.of(2, 3), List.of(4)))
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .interruptIf(list -> list.size() > 1)
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .accumulate(List::copyOf)
            .accumulate(List::copyOf)
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(List.of(List.of(1), List.of(), List.of(4)), output.get(flow));
    }

    /* An inner generator with nothing to generate: its accumulator runs once for that outer item, with no item */
    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testEmptyInnerStream(Runtimes runtime, int parallelism) throws Exception
    {
        var flow = Flow.from(() -> List.of(2, 0, 1))
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .stream(n -> new IterableGenerator<>(Collections.nCopies(n, "x"))).setMaxParallelism(parallelism)
            .accumulate(Collection::size)
            .accumulate(List::copyOf)
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(List.of(2, 0, 1), output.get(flow));
    }

    /* Within an item, a step can wait for another step of the same item */
    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testWaitForWithinAnItem(Runtimes runtime, int parallelism) throws Exception
    {
        var events = Collections.synchronizedList(new ArrayList<String>());
        var items = Flow.from(() -> List.of(1, 2, 3)).stream(IterableGenerator::new).setMaxParallelism(parallelism);
        var logged = items.sink(i -> events.add("log " + i));
        var flow = items.waitFor(logged).sink(i -> events.add("store " + i));

        runtime.run(flow);

        for (int i = 1; i <= 3; i++)
            Assertions.assertTrue(events.indexOf("log " + i) < events.indexOf("store " + i), events.toString());
    }

    /* An outer item's step waits for the accumulation of the stream that item started */
    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testWaitForAnInnerAccumulator(Runtimes runtime, int parallelism) throws Exception
    {
        var stored = Collections.synchronizedList(new ArrayList<Integer>());
        var outer = Flow.from(() -> List.of(List.of(1, 2), List.of(3))).stream(IterableGenerator::new).setMaxParallelism(parallelism);
        var accumulated = outer.stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .driftSink(stored::add)
            .accumulate(Collection::size)
        ;
        var flow = outer.waitFor(accumulated)
            .pipe(list -> stored.containsAll(list))
            .accumulate(List::copyOf)
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(List.of(true, true), output.get(flow));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAccumulatingOutsideAnyStreamIsRejected(Runtimes runtime)
    {
        var flow = Flow.from(() -> 1).accumulate();

        Assertions.assertThrows(CompilationException.class, () -> runtime.compile(flow));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testCollectingInsideAStreamIsRejected(Runtimes runtime)
    {
        var flow = Flow.from(() -> List.of(1)).stream(IterableGenerator::new).collect();

        Assertions.assertThrows(CompilationException.class, () -> runtime.compile(flow));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testJoiningTwoStreamsIsRejected(Runtimes runtime)
    {
        var left = Flow.from(() -> List.of(1)).stream(IterableGenerator::new);
        var right = Flow.from(() -> List.of(2)).stream(IterableGenerator::new);
        var flow = left.join(right, Integer::sum).accumulate();

        Assertions.assertThrows(CompilationException.class, () -> runtime.compile(flow));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testJoiningSiblingInnerStreamsIsRejected(Runtimes runtime)
    {
        var outer = Flow.from(() -> List.of(List.of(1))).stream(IterableGenerator::new);
        var left = outer.stream(IterableGenerator::new);
        var right = outer.stream(IterableGenerator::new);
        var flow = left.join(right, Integer::sum).accumulate().accumulate();

        Assertions.assertThrows(CompilationException.class, () -> runtime.compile(flow));
    }

    private static Accumulator<Integer, Integer> sum()
    {
        return values -> values.stream().mapToInt(Integer::intValue).sum();
    }

    /* Lets items overtake each other on the parallel runtimes */
    private static int jitter(int value) throws InterruptedException
    {
        Thread.sleep((value * 7) % 3);
        return value;
    }
}
