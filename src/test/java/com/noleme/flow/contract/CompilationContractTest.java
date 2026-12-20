package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.compiler.CompilationException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;

/**
 * Compilation behaviours every compiler shares.
 */
public class CompilationContractTest
{
    private static final Duration LIMIT = Duration.ofSeconds(5);

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testCycleThroughAfterIsRejected(Runtimes runtime)
    {
        var source = Flow.from(() -> 1);
        var tail = source.pipe(i -> i + 1).pipe(i -> i * 2);
        source.after(tail);

        Assertions.assertTimeoutPreemptively(LIMIT, () -> Assertions.assertThrows(CompilationException.class, () -> runtime.compiler().compile(tail)));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testCycleBetweenSourcesIsRejected(Runtimes runtime)
    {
        var a = Flow.from(() -> "a");
        var b = Flow.from(() -> "b");
        var c = Flow.from(() -> "c");
        a.after(b);
        b.after(c);
        c.after(a);

        Assertions.assertTimeoutPreemptively(LIMIT, () -> Assertions.assertThrows(CompilationException.class, () -> runtime.compiler().compile(a)));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testCycleDownstreamOfAValidSourceIsRejected(Runtimes runtime)
    {
        var source = Flow.from(() -> 1);
        var a = source.pipe(i -> i + 1);
        var b = a.pipe(i -> i * 2);
        var c = b.pipe(i -> i - 3);
        a.after(c);

        Assertions.assertTimeoutPreemptively(LIMIT, () -> Assertions.assertThrows(CompilationException.class, () -> runtime.compiler().compile(source)));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testDiamondWithAfterCompilesAndRuns(Runtimes runtime) throws Exception
    {
        var trace = new StringBuffer();
        var source = Flow.from(() -> 1);
        var left = source.pipe(i -> i + 1);
        var right = source.pipe(i -> i * 10);
        var join = left.join(right, Integer::sum);
        var log = Flow.from(() -> "log").sink(trace::append);
        log.after(join);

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

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testDirectReversalIsRejectedWhenDeclared(Runtimes runtime)
    {
        var source = Flow.from(() -> 1);
        var pipe = source.pipe(i -> i + 1);

        Assertions.assertThrows(RuntimeException.class, () -> source.after(pipe));
    }
}
