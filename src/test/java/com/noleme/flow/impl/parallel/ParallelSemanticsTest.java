package com.noleme.flow.impl.parallel;

import com.noleme.flow.Concurrency;
import com.noleme.flow.Flow;
import com.noleme.flow.FlowAssertion;
import com.noleme.flow.ParallelOptions;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.node.Node;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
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

        var output = new ParallelCompiler(2, true).compile(a, b).run(Input.empty());

        Assertions.assertTrue(output.get(a), "the two branches did not run at the same time");
        Assertions.assertTrue(output.get(b), "the two branches did not run at the same time");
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

        var output = new ParallelCompiler(4, true).compile(result).run(Input.empty());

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

        var output = new ParallelCompiler(4, true).compile(result).run(Input.empty());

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

        var output = new ParallelCompiler(4, true).compile(result).run(Input.empty());

        Assertions.assertEquals(50, output.get(result));
        Assertions.assertEquals(1, inGenerate.max());
    }

    @Test
    void testThreadCountCapsActorsInFlight() throws Exception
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

        Flow.runAsParallel(2, nodes.toArray(new Node[0]));

        Assertions.assertEquals(2, inFlight.max());
    }

    @Test
    void testRuntimeWithoutAutoRefreshRunsAgainAndAfterShutdown() throws Exception
    {
        var result = Flow.from(() -> List.of(1, 2, 3)).stream(IterableGenerator::new).pipe(i -> i * 2).accumulate(Collection::size).collect();
        var runtime = new ParallelCompiler(2, false).compile(result);

        Assertions.assertEquals(3, runtime.run(Input.empty()).get(result));
        Assertions.assertEquals(3, runtime.run(Input.empty()).get(result));

        runtime.shutdownThreadPool();

        Assertions.assertEquals(3, runtime.run(Input.empty()).get(result));
        runtime.shutdownThreadPool();
    }

    @Test
    void testRunAsParallelWithAThreadCount() throws Exception
    {
        var assertion = new FlowAssertion();
        var flow = Flow.from(() -> "This is my string.").sink(str -> assertion.activate());

        Flow.runAsParallel(2, flow);

        Assertions.assertTrue(assertion.isActivated());
    }

    @Test
    void testRunAsParallelWithAProvidedExecutor() throws Exception
    {
        var assertion = new FlowAssertion();
        var flow = Flow.from(() -> "This is my string.").sink(str -> assertion.activate());

        Flow.runAsParallel(() -> Executors.newFixedThreadPool(2), Input.empty(), flow);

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
            ((ParallelRuntime) runtime).shutdownThreadPool();
            Assertions.assertTrue(runtime.run().get(result).startsWith("provided-"));

            Assertions.assertEquals(1, provided.get());
            Assertions.assertFalse(pool.isShutdown());
        }
        finally {
            pool.shutdown();
        }
    }

    @Test
    void testLegacyAutoRefreshShutsTheProvidedExecutorDownAfterEachRun() throws Exception
    {
        List<ExecutorService> pools = new ArrayList<>();
        var result = Flow.from(() -> 1).collect();
        var runtime = new ParallelCompiler(() -> {
            var pool = Executors.newFixedThreadPool(2);
            pools.add(pool);
            return pool;
        }, true).compile(result);

        runtime.run();
        runtime.run();

        Assertions.assertEquals(2, pools.size());
        Assertions.assertTrue(pools.stream().allMatch(ExecutorService::isShutdown));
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
        public boolean hasNext()
        {
            return this.next.get() < this.count;
        }

        @Override
        public Integer generate() throws Exception
        {
            return this.gauge.during(() -> {
                Thread.yield();
                return this.next.getAndIncrement();
            });
        }
    }
}
