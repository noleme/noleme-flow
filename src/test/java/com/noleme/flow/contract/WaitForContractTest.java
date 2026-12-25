package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.Window;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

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
    void testWaitingForAWholeStream(Runtimes runtime) throws Exception
    {
        var saved = new AtomicInteger();
        var numbers = Flow.stream(() -> new IterableGenerator<>(List.of(1, 2, 3, 4, 5))).setMaxParallelism(3);
        var sink = numbers.interruptIf(i -> i == 2).sink(_ -> {
            Thread.sleep(5);
            saved.incrementAndGet();
        });
        var after = Flow.from(() -> "saved ").waitFor(sink).pipe(text -> text + saved.get()).collect();

        Assertions.assertEquals("saved 4", runtime.run(after).get(after));
    }

    /* Whatever became of its items, or whether it even started, as for an accumulator */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAStreamIsOverWithoutItems(Runtimes runtime) throws Exception
    {
        var empty = Flow.stream(() -> new IterableGenerator<>(List.<Integer>of())).pipe(i -> i);
        var skipped = Flow.stream(() -> new IterableGenerator<>(List.of(1, 2))).interruptIf(_ -> true).pipe(i -> i);
        var never = Flow.from(() -> List.of(1, 2)).interruptIf(_ -> true).stream(IterableGenerator::new).pipe(i -> i);
        var after = Flow.from(() -> "after").waitFor(empty, skipped, never).collect();
        /* What it waits for beside that still blocks it */
        var blocked = Flow.from(() -> "after").waitFor(empty, Flow.from(() -> 1).interrupt()).collect();

        var output = runtime.run(after, blocked);

        Assertions.assertEquals("after", output.get(after));
        Assertions.assertFalse(output.has(blocked));
    }

    /* Each item for a stream of its own, and the root for all of them */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAnItemWaitsForItsOwnStream(Runtimes runtime) throws Exception
    {
        Map<Integer, Integer> saved = new ConcurrentHashMap<>();
        var files = Flow.stream(() -> new IterableGenerator<>(List.of(0, 1, 2, 3))).setMaxParallelism(3);
        var lines = files.interruptIf(file -> file == 2)
            .stream(file -> new IterableGenerator<>(Collections.nCopies(file, file))).setMaxParallelism(2)
            .pipe(file -> saved.merge(file, 1, Integer::sum))
        ;
        var each = files.waitFor(lines).pipe(file -> file + ":" + saved.getOrDefault(file, 0)).accumulate(List::copyOf).collect();
        var all = Flow.from(() -> 0).waitFor(lines).pipe(_ -> saved.values().stream().mapToInt(i -> i).sum()).collect();

        var output = runtime.run(each, all);

        Assertions.assertEquals(List.of("0:0", "1:1", "2:0", "3:3"), output.get(each));
        Assertions.assertEquals(4, output.get(all));
    }

    /* An endless stream has to be ended for something to come after it. What waits for it is a use of it, as an accumulator is */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWaitingForAnEndlessStream(Runtimes runtime) throws Exception
    {
        var last = new AtomicInteger();
        var next = new AtomicInteger();
        var numbers = Flow.stream(() -> () -> Next.item(next.getAndIncrement()));
        var ended = numbers.until(numbers, i -> i == 20).pipe(i -> last.accumulateAndGet(i, Math::max));
        var after = Flow.from(() -> "up to ").waitFor(ended).pipe(text -> text + last.get()).collect();

        Assertions.assertEquals("up to 20", runtime.run(after).get(after));
    }

    /* The stream is there for others to read, and still goes on to its own end */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWaitingForAStreamThatOthersRead(Runtimes runtime) throws Exception
    {
        var seen = new AtomicInteger();
        var rates = Flow.stream(() -> new IterableGenerator<>(List.of(1, 2, 3, 4, 5, 6))).pipe(i -> {
            seen.incrementAndGet();
            return i;
        });
        var read = Flow.stream(() -> new IterableGenerator<>(List.of(1))).join(Window.soFar(rates), (i, _) -> i).sink(_ -> {});
        var after = Flow.from(() -> "rates: ").waitFor(rates).pipe(text -> text + seen.get()).collect();

        Assertions.assertEquals("rates: 6", runtime.run(read, after).get(after));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWaitingForAStreamNextToItsOwnIsRejected(Runtimes runtime)
    {
        var one = Flow.from(() -> List.of(1)).stream(IterableGenerator::new);
        var other = Flow.from(() -> List.of(2)).stream(IterableGenerator::new);
        var waiting = one.waitFor(other).accumulate().collect();

        Assertions.assertThrows(CompilationException.class, () -> runtime.compile(waiting));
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
