package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Watermarks;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;

/**
 * Compilation behaviours every compiler shares.
 */
class CompilationContractTest
{
    private static final Duration LIMIT = Duration.ofSeconds(5);

    /* Its accumulator runs once the stream closed, and the stream's items wait for the accumulator */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamWaitingForItsOwnAccumulatorIsRejected(Runtimes runtime)
    {
        var stream = Flow.from(() -> List.of(1, 2)).stream(IterableGenerator::new);
        var accumulated = stream.accumulate();
        var waiting = stream.waitFor(accumulated).accumulate().collect();

        Assertions.assertTimeoutPreemptively(LIMIT, () -> Assertions.assertThrows(CompilationException.class, () -> runtime.compile(waiting)));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testCycleThroughALongerChainIsRejected(Runtimes runtime)
    {
        var stream = Flow.from(() -> List.of(1, 2)).stream(IterableGenerator::new);
        var sink = stream.pipe(i -> i * 2).accumulate().pipe(Collection::size).sink(size -> {});
        var waiting = stream.pipe(i -> i + 1).waitFor(sink).accumulate().collect();

        Assertions.assertTimeoutPreemptively(LIMIT, () -> Assertions.assertThrows(CompilationException.class, () -> runtime.compile(waiting)));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testCycleBetweenStreamsIsRejected(Runtimes runtime)
    {
        var a = Flow.from(() -> List.of(1)).stream(IterableGenerator::new);
        var b = Flow.from(() -> List.of(2)).stream(IterableGenerator::new);
        var accumulatedA = a.accumulate();
        var accumulatedB = b.waitFor(accumulatedA).accumulate();
        var cycle = a.waitFor(accumulatedB).accumulate().collect();

        Assertions.assertTimeoutPreemptively(LIMIT, () -> Assertions.assertThrows(CompilationException.class, () -> runtime.compile(cycle)));
    }

    /* waitFor creates the waiting node, so waiting for a node downstream of the current one forms no cycle */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWaitingForADownstreamNodeIsNoCycle(Runtimes runtime) throws Exception
    {
        var source = Flow.from(() -> 1);
        var tail = source.pipe(i -> i + 1).pipe(i -> i * 2).collect("tail");
        var waiting = source.waitFor(tail).collect("waiting");

        var output = runtime.run(waiting);

        Assertions.assertEquals(4, output.get("tail", Integer.class));
        Assertions.assertEquals(1, output.get("waiting", Integer.class));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testDiamondWithWaitForCompilesAndRuns(Runtimes runtime) throws Exception
    {
        var trace = new StringBuffer();
        var source = Flow.from(() -> 1);
        var left = source.pipe(i -> i + 1);
        var right = source.pipe(i -> i * 10);
        var join = left.join(right, Integer::sum);
        var log = Flow.from(() -> "log").waitFor(join).sink(trace::append);

        var output = runtime.run(join.collect("sum"), log);

        Assertions.assertEquals(12, output.get("sum", Integer.class));
        Assertions.assertEquals("log", trace.toString());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStackedDiamondsCompileQuickly(Runtimes runtime) throws Exception
    {
        FlowOut<Integer> current = Flow.from(() -> 0);
        for (int i = 0; i < 30; i++)
            current = current.pipe(v -> v + 1).join(current.pipe(v -> v + 1), Math::max);
        var result = current.collect("result");

        var output = Assertions.assertTimeoutPreemptively(Duration.ofSeconds(1), () -> runtime.run(result));

        Assertions.assertEquals(30, output.get("result", Integer.class));
    }

    /* An if and its else, which meet again */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStackedAlternativesCompileQuickly(Runtimes runtime) throws Exception
    {
        FlowOut<Integer> current = Flow.from(() -> 0);
        for (int i = 0; i < 30; i++)
            current = current.interruptIf(v -> v > 0).or(current.interruptIf(v -> v == 0));
        var result = current.collect("result");

        var output = Assertions.assertTimeoutPreemptively(LIMIT, () -> runtime.run(result));

        Assertions.assertEquals(0, output.get("result", Integer.class));
    }

    /* They would take too much of the stack for whatever calls itself from one step to the next */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testLongChains(Runtimes runtime) throws Exception
    {
        FlowOut<Integer> fallbacks = Flow.from(() -> 1);
        FlowOut<Integer> steps = Flow.stream(() -> new IterableGenerator<>(List.of(2)));
        for (int i = 0; i < 10_000; i++)
        {
            fallbacks = fallbacks.orElse(() -> 0);
            steps = steps.pipe(v -> v);
        }
        var fallback = fallbacks.collect();
        var last = steps.timed(_ -> Instant.EPOCH, Watermarks.bounded(Duration.ZERO)).accumulate(List::copyOf).collect();

        var output = runtime.run(fallback, last);

        Assertions.assertEquals(1, output.get(fallback));
        Assertions.assertEquals(List.of(2), output.get(last));
    }
}
