package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * waitFor(…) passes a value through once the nodes it waits for completed, with a join's semantics. Cycles are in
 * {@link CompilationContractTest}.
 */
class WaitForContractTest
{
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testValuePassesThroughOnceTheOthersCompleted(Runtimes runtime) throws Exception
    {
        Queue<String> trace = new ConcurrentLinkedQueue<>();
        var other = Flow.from(() -> "other").pipe(s -> { trace.add(s); return s.length(); });
        var waiting = Flow.from(() -> 5).waitFor(other).pipe(i -> { trace.add("waiting"); return i * 2; }).collect();

        var output = runtime.run(waiting);

        Assertions.assertEquals(10, output.get(waiting));
        Assertions.assertEquals(List.of("other", "waiting"), new ArrayList<>(trace));
    }

    /* A sink is found through the node that waits for it */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWaitingForASink(Runtimes runtime) throws Exception
    {
        Queue<String> trace = new ConcurrentLinkedQueue<>();
        var load = Flow.from(() -> "load").sink(trace::add);
        var after = Flow.from(() -> "after").waitFor(load).sink(trace::add);

        runtime.run(after);

        Assertions.assertEquals(List.of("load", "after"), new ArrayList<>(trace));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWaitingForAnAccumulator(Runtimes runtime) throws Exception
    {
        Queue<String> trace = new ConcurrentLinkedQueue<>();
        var accumulated = Flow.from(() -> List.of(1, 2, 3))
            .stream(IterableGenerator::new)
            .pipe(i -> { trace.add("item"); return i; })
            .accumulate(Collection::size)
        ;
        var after = Flow.from(() -> "after").waitFor(accumulated).sink(trace::add);

        runtime.run(accumulated.collect(), after);

        Assertions.assertEquals(List.of("item", "item", "item", "after"), new ArrayList<>(trace));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testBlockedWhenWhatItWaitsForIsInterrupted(Runtimes runtime) throws Exception
    {
        var completed = Flow.from(() -> 1).collect();
        var interrupted = Flow.from(() -> 2).interrupt();
        var waiting = Flow.from(() -> 3).waitFor(completed, interrupted).collect();
        var independent = Flow.from(() -> 4).collect();

        var output = runtime.run(waiting, independent);

        Assertions.assertFalse(output.has(waiting));
        Assertions.assertEquals(1, output.get(completed));
        Assertions.assertEquals(4, output.get(independent));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWaitingForAStreamNodeIsRejected(Runtimes runtime)
    {
        var generator = Flow.from(() -> List.of(1)).stream(IterableGenerator::new);
        var pipe = generator.pipe(i -> i);
        var accumulated = pipe.accumulate();
        var waitsForPipe = Flow.from(() -> 1).waitFor(pipe).collect();
        var waitsForGenerator = Flow.from(() -> 1).waitFor(generator).collect();

        Assertions.assertThrows(CompilationException.class, () -> runtime.compile(accumulated, waitsForPipe));
        Assertions.assertThrows(CompilationException.class, () -> runtime.compile(accumulated, waitsForGenerator));
    }

    /* Each item of a stream waits for a node that runs once */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamItemsWaitForASingleValue(Runtimes runtime) throws Exception
    {
        var created = new AtomicBoolean();
        var create = Flow.from(() -> "table").sink(_ -> created.set(true));
        var inserted = Flow.from(() -> List.of(1, 2, 3))
            .stream(IterableGenerator::new)
            .waitFor(create)
            .pipe(i -> created.get() ? i : -i)
            .accumulate(WaitForContractTest::sorted)
            .collect()
        ;

        var output = runtime.run(inserted);

        Assertions.assertEquals(List.of(1, 2, 3), output.get(inserted));
    }

    /* The accumulator is never blocked: it receives no item */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamItemsAreBlockedWhenWhatTheyWaitForIsInterrupted(Runtimes runtime) throws Exception
    {
        var interrupted = Flow.from(() -> 1).interrupt();
        var count = Flow.from(() -> List.of(1, 2, 3))
            .stream(IterableGenerator::new)
            .waitFor(interrupted)
            .pipe(i -> i * 2)
            .accumulate(Collection::size)
            .collect()
        ;

        var output = runtime.run(count);

        Assertions.assertEquals(0, output.get(count));
    }

    private static <T extends Comparable<T>> List<T> sorted(Collection<T> items)
    {
        var list = new ArrayList<>(items);
        list.sort(null);
        return list;
    }
}
