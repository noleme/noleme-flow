package com.noleme.flow.impl.parallel;

import com.noleme.flow.Concurrency;
import com.noleme.flow.Flow;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.FlowAssertion;
import com.noleme.flow.ParallelOptions;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.node.Node;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * What the parallel runtime guarantees about concurrency, which a rewrite has to keep.
 * Actors meet on barriers and latches with timeouts: a runtime that serializes them makes the test fail, not hang.
 */
class ParallelSemanticsTest
{
    @Test
    void testIndependentBranchesOverlap() throws Exception
    {
        var latch = new CountDownLatch(2);
        var a = Flow.from(() -> meet(latch)).collect();
        var b = Flow.from(() -> meet(latch)).collect();

        var output = Flow.createParallel(Concurrency.of(2), a, b).run();

        Assertions.assertTrue(output.get(a), "the two branches did not run at the same time");
        Assertions.assertTrue(output.get(b), "the two branches did not run at the same time");
    }

    /* The first item of a key only ends once every item of the others has: with two places, those behind it can't take one */
    @Test
    void testABusyKeyLeavesThePlacesToTheOthers() throws Exception
    {
        var others = new CountDownLatch(8);
        var result = Flow.stream(() -> new IterableGenerator<>(BUSY)).setMaxParallelism(2, key -> key)
            .pipe(key -> unlessBusy(key, others))
            .accumulate(Collection::size)
            .collect()
        ;

        Assertions.assertEquals(12, Flow.createParallel(Concurrency.of(4), result).run().get(result));
    }

    /* The items behind the busy one tell their time without waiting for it: those after them couldn't go on otherwise */
    @Test
    void testABusyKeyDoesntHoldTheTimeBack() throws Exception
    {
        var others = new CountDownLatch(8);
        var result = Flow.stream(() -> new IterableGenerator<>(BUSY)).setMaxParallelism(2, key -> key)
            .timed(_ -> Instant.EPOCH, Watermarks.bounded(Duration.ZERO))
            .pipe(key -> unlessBusy(key, others))
            .accumulate(Window.tumbling(Duration.ofMinutes(1)), (_, keys) -> keys.size())
            .accumulate(List::copyOf)
            .collect()
        ;

        Assertions.assertEquals(List.of(12), Flow.createParallel(Concurrency.of(4), result).run().get(result));
    }

    @Test
    void testMaxParallelismIsReachedAndNeverExceeded() throws Exception
    {
        var inFlight = new Gauge();
        var barrier = new CyclicBarrier(3);
        var result = Flow.from(() -> List.of(1, 2, 3, 4, 5, 6, 7, 8, 9))
            .stream(IterableGenerator::new).setMaxParallelism(3)
            .pipe(i -> inFlight.during(() -> {
                barrier.await(5, TimeUnit.SECONDS);
                return i;
            }))
            .accumulate(Collection::size)
            .collect()
        ;

        var output = Flow.createParallel(Concurrency.of(4), result).run();

        Assertions.assertEquals(9, output.get(result));
        Assertions.assertEquals(3, inFlight.max());
    }

    @Test
    void testStreamItemsRunOneAtATimeByDefault() throws Exception
    {
        var inFlight = new Gauge();
        var barrier = new CyclicBarrier(2);
        var result = Flow.from(() -> List.of(1, 2, 3, 4))
            .stream(IterableGenerator::new)
            .pipe(i -> inFlight.during(() -> {
                /* Two items in flight would meet here; one at a time, each waits out the timeout */
                try {
                    barrier.await(50, TimeUnit.MILLISECONDS);
                }
                catch (TimeoutException e) {
                    barrier.reset();
                }
                return i;
            }))
            .accumulate(Collection::size)
            .collect()
        ;

        var output = Flow.createParallel(Concurrency.of(4), result).run();

        Assertions.assertEquals(4, output.get(result));
        Assertions.assertEquals(1, inFlight.max());
    }

    @Test
    void testGenerateIsNeverCalledConcurrently() throws Exception
    {
        var inGenerate = new Gauge();
        var result = Flow.from(() -> 50)
            .stream(count -> new Counting(count, inGenerate)).setMaxParallelism(4)
            .pipe(i -> i * 2)
            .accumulate(Collection::size)
            .collect()
        ;

        var output = Flow.createParallel(Concurrency.of(4), result).run();

        Assertions.assertEquals(50, output.get(result));
        Assertions.assertEquals(1, inGenerate.max());
    }

    @Test
    void testConcurrencyCapsActorsInFlight() throws Exception
    {
        var inFlight = new Gauge();
        var barrier = new CyclicBarrier(2);
        List<Node> nodes = new ArrayList<>();
        for (int i = 0; i < 4; i++)
        {
            nodes.add(Flow.from(() -> inFlight.during(() -> {
                barrier.await(5, TimeUnit.SECONDS);
                return 1;
            })).collect());
        }

        Flow.createParallel(Concurrency.of(2), nodes.toArray(new Node[0])).run();

        Assertions.assertEquals(2, inFlight.max());
    }

    @Test
    void testRuntimeRunsAgain() throws Exception
    {
        var result = Flow.from(() -> List.of(1, 2, 3)).stream(IterableGenerator::new).pipe(i -> i * 2).accumulate(Collection::size).collect();
        var runtime = Flow.createParallel(Concurrency.of(2), result);

        Assertions.assertEquals(3, runtime.run(Input.empty()).get(result));
        Assertions.assertEquals(3, runtime.run(Input.empty()).get(result));
        Assertions.assertEquals(3, runtime.run(Input.empty()).get(result));
    }

    @Test
    void testCreateParallelWithAConcurrency() throws Exception
    {
        var assertion = new FlowAssertion();
        var flow = Flow.from(() -> "This is my string.").sink(str -> assertion.activate());

        Flow.createParallel(Concurrency.of(2), flow).run();

        Assertions.assertTrue(assertion.isActivated());
    }

    @Test
    void testCreateParallelWithAProvidedExecutor() throws Exception
    {
        var assertion = new FlowAssertion();
        var flow = Flow.from(() -> "This is my string.").sink(str -> assertion.activate());

        try (var pool = Executors.newFixedThreadPool(2)) {
            Flow.createParallel(ParallelOptions.of(Concurrency.of(2), () -> pool), flow).run(Input.empty());
        }

        Assertions.assertTrue(assertion.isActivated());
    }

    @Test
    void testProvidedExecutorIsUsedAsIsAndNeverShutDown() throws Exception
    {
        var pool = Executors.newFixedThreadPool(2, Thread.ofPlatform().name("provided-", 0).factory());
        var provided = new AtomicInteger();
        var result = Flow.from(() -> Thread.currentThread().getName()).collect();
        var runtime = Flow.createParallel(ParallelOptions.of(Concurrency.Strategy.UNBOUNDED, () -> {
            provided.incrementAndGet();
            return pool;
        }), result);

        try {
            Assertions.assertTrue(runtime.run().get(result).startsWith("provided-"));
            Assertions.assertTrue(runtime.run().get(result).startsWith("provided-"));

            Assertions.assertEquals(1, provided.get());
            Assertions.assertFalse(pool.isShutdown());
        }
        finally {
            pool.shutdown();
        }
    }

    private static boolean meet(CountDownLatch latch) throws InterruptedException
    {
        latch.countDown();
        return latch.await(5, TimeUnit.SECONDS);
    }

    /**
     * Counts the callers inside {@link #during}, and remembers the highest count.
     */
    private static class Gauge
    {
        private final AtomicInteger current = new AtomicInteger();
        private final AtomicInteger max = new AtomicInteger();

        <T> T during(Action<T> action) throws Exception
        {
            this.max.accumulateAndGet(this.current.incrementAndGet(), Math::max);
            try {
                return action.run();
            }
            finally {
                this.current.decrementAndGet();
            }
        }

        int max()
        {
            return this.max.get();
        }
    }

    private interface Action<T>
    {
        T run() throws Exception;
    }

    private static class Counting implements Generator<Integer>
    {
        private final int count;
        private final Gauge gauge;
        private final AtomicInteger next = new AtomicInteger();

        Counting(int count, Gauge gauge)
        {
            this.count = count;
            this.gauge = gauge;
        }

        @Override
        public Next<Integer> next() throws Exception
        {
            if (this.next.get() >= this.count)
                return Next.end();
            return Next.item(this.gauge.during(() -> {
                Thread.yield();
                return this.next.getAndIncrement();
            }));
        }
    }
    private static final List<String> BUSY = List.of("busy", "busy", "busy", "busy", "a", "b", "c", "d", "a", "b", "c", "d");

    private static String unlessBusy(String key, CountDownLatch others) throws Exception
    {
        if (!key.equals("busy"))
            others.countDown();
        else if (!others.await(5, TimeUnit.SECONDS))
            throw new TimeoutException("the other keys wait for the busy one");
        return key;
    }

}
