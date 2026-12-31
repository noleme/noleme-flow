package com.noleme.flow.impl.parallel;

import com.noleme.flow.Concurrency;
import com.noleme.flow.Endable;
import com.noleme.flow.Flow;
import com.noleme.flow.Window;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.compiler.FlowRuntime;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.Output;
import com.noleme.flow.node.Node;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;
import java.util.stream.IntStream;

/**
 * Runs flows on real virtual threads, with actors that pause at random to shuffle completion order: the outputs stay
 * exact, generators stay confined to one call at a time, concurrent runs of one runtime stay apart, and the caps hold.
 */
class ParallelStressTest
{
    private static final int RUNS = 100;

    @Test
    void testOutputsAreExactAndGeneratorsConfined() throws Exception
    {
        var flow = new Shape();
        var runtime = Flow.createParallel(Concurrency.Strategy.UNBOUNDED, flow.nodes());

        for (int run = 0; run < RUNS; run++)
            flow.check(runtime, 40 + run, 1 + run % 5);
    }

    @Test
    void testConcurrentRunsOfOneRuntimeAreIndependent() throws Exception
    {
        var flow = new Shape();
        var runtime = Flow.createParallel(Concurrency.Strategy.UNBOUNDED, flow.nodes());

        try (ExecutorService callers = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> runs = new ArrayList<>();
            for (int run = 0; run < RUNS; run++)
            {
                int count = 20 + run;
                int factor = 1 + run % 7;
                runs.add(callers.submit((Callable<Void>) () -> {
                    flow.check(runtime, count, factor);
                    return null;
                }));
            }
            for (Future<?> run : runs)
                run.get();
        }
    }

    @Test
    void testConcurrencyCapHolds() throws Exception
    {
        for (int cap : List.of(1, 2, 3))
        {
            var gauge = new Gauge();
            List<Node> nodes = new ArrayList<>();
            for (int i = 0; i < 16; i++)
                nodes.add(Flow.from(() -> gauge.during(() -> jitter(1))).collect());
            nodes.add(Flow.from(() -> 32)
                .stream(Confined::new).setMaxParallelism(8)
                .pipe(i -> gauge.during(() -> jitter(i)))
                .accumulate(Collection::size)
                .collect()
            );

            var runtime = Flow.createParallel(Concurrency.of(cap), nodes.toArray(Node[]::new));
            for (int run = 0; run < 5; run++)
                runtime.run();

            Assertions.assertTrue(gauge.max() <= cap, "cap " + cap + ", but " + gauge.max() + " actors ran at once");
        }
    }

    @Test
    void testStreamParallelismCapHolds() throws Exception
    {
        var gauge = new Gauge();
        var result = Flow.from(() -> 64)
            .stream(Confined::new).setMaxParallelism(3)
            .pipe(i -> gauge.during(() -> jitter(i)))
            .pipe(i -> gauge.during(() -> jitter(i)))
            .accumulate(Collection::size)
            .collect()
        ;
        var runtime = Flow.createParallel(Concurrency.Strategy.UNBOUNDED, result);

        for (int run = 0; run < 5; run++)
            Assertions.assertEquals(64, runtime.run().get(result));
        Assertions.assertTrue(gauge.max() <= 3, gauge.max() + " items of a stream capped at 3 ran at once");
    }

    /* Each instance of an inner stream has a cap of its own: at most 3 outer items, each with at most 2 inner items, at once */
    @Test
    void testNestedStreamsAreExactAndCappedPerInstance() throws Exception
    {
        var gauge = new Gauge();
        var result = Flow.from(() -> 24)
            .stream(Confined::new).setMaxParallelism(3)
            .stream(i -> new Confined(i % 5)).setMaxParallelism(2)
            .pipe(i -> gauge.during(() -> jitter(i)))
            .accumulate(List::copyOf)
            .accumulate(List::copyOf)
            .collect()
        ;
        var runtime = Flow.createParallel(Concurrency.Strategy.UNBOUNDED, result);
        var expected = IntStream.range(0, 24)
            .mapToObj(i -> IntStream.range(0, i % 5).boxed().toList())
            .toList()
        ;

        for (int run = 0; run < 20; run++)
            Assertions.assertEquals(expected, runtime.run().get(result));
        Assertions.assertTrue(gauge.max() <= 6, gauge.max() + " inner items ran at once, above 3 × 2");
    }

    /* The control stream generates again only once its signal was taken into account: the item running by then finishes */
    @Test
    void testTheItemInFlightWhenAStreamEndsFinishes() throws Exception
    {
        var running = new CountDownLatch(1);
        var ended = new CountDownLatch(1);
        var generated = new AtomicInteger();
        var control = Flow.stream(() -> {
            var calls = new AtomicInteger();
            return () -> {
                if (calls.getAndIncrement() == 0)
                {
                    running.await();
                    return Next.item("stop");
                }
                ended.countDown();
                return Next.end();
            };
        });
        var result = Flow.stream(() -> () -> Next.item(generated.getAndIncrement()))
            .until(control, _ -> true)
            .pipe(i -> {
                running.countDown();
                ended.await();
                return i;
            })
            .accumulate(List::copyOf)
            .collect()
        ;

        Assertions.assertEquals(List.of(0), Flow.createParallel(Concurrency.Strategy.UNBOUNDED, result).run().get(result));
        Assertions.assertEquals(1, generated.get());
    }

    /* Where an endless stream ends varies, but it has no gap, and what its items read from the other never goes back */
    @Test
    void testRelatedStreamsStayInOrder() throws Exception
    {
        var control = Flow.stream(() -> new Confined(10));
        var status = Flow.stream(() -> new Confined(Integer.MAX_VALUE)).setMaxParallelism(3).pipe(ParallelStressTest::jitter);
        var result = Flow.stream(() -> new Confined(Integer.MAX_VALUE)).setMaxParallelism(4)
            .until(control, i -> i == 9)
            .join(Window.soFar(status), (i, latest) -> jitter(List.of(i, latest.orElse(-1))))
            .accumulate(List::copyOf)
            .collect()
        ;
        var runtime = Flow.createParallel(Concurrency.Strategy.UNBOUNDED, result);

        for (int run = 0; run < RUNS; run++)
        {
            var pairs = runtime.run().get(result);
            Assertions.assertEquals(IntStream.range(0, pairs.size()).boxed().toList(), pairs.stream().map(List::getFirst).toList());
            var read = pairs.stream().map(List::getLast).toList();
            Assertions.assertEquals(read.stream().sorted().toList(), read);
        }
    }

    /* Whenever the run ends, all the items of the stream went through both branches, and the independent import is complete or absent */
    @Test
    void testEndingAtAnyTime() throws Exception
    {
        var latest = new AtomicReference<Endless>();
        var stream = Flow.stream(() -> {
            latest.set(new Endless());
            return latest.get();
        }).setMaxParallelism(4).pipe(ParallelStressTest::jitter);
        var all = stream.accumulate(List::copyOf).collect();
        var count = stream.interruptIf(i -> i % 2 == 0).<Integer>accumulate(() -> 0, (sum, _) -> sum + 1).collect();
        var imported = Flow.from(() -> jitter(32)).stream(Confined::new).setMaxParallelism(4).pipe(ParallelStressTest::jitter).accumulate(Collection::size).collect();
        int whole = 0;
        for (var concurrency : List.of(Concurrency.Strategy.UNBOUNDED, Concurrency.of(1), Concurrency.of(3)))
        {
            var runtime = Flow.createParallel(concurrency, all, count, imported);
            for (int run = 0; run < RUNS; run++)
            {
                var started = runtime.start();
                LockSupport.parkNanos(run * 20_000L);
                started.end();
                var output = started.output();

                Assertions.assertEquals(output.has(all), output.has(count));
                if (output.has(all))
                {
                    int items = latest.get().items.next;
                    Assertions.assertEquals(IntStream.range(0, items).boxed().toList(), output.get(all));
                    Assertions.assertEquals(items / 2, output.get(count));
                }
                if (output.has(imported))
                    Assertions.assertEquals(32, output.get(imported));
                whole += output.has(imported) ? 1 : 0;
            }
        }
        Assertions.assertTrue(whole > RUNS / 2, "only " + whole + " imports were complete");
    }

    /* Closing a generator counts against the cap as a step does, and none is left open */
    @Test
    void testClosingsCountAgainstTheConcurrencyCap() throws Exception
    {
        for (int cap : List.of(1, 3))
        {
            var gauge = new Gauge();
            var open = new AtomicInteger();
            var result = Flow.from(() -> 24)
                .stream(Confined::new).setMaxParallelism(8)
                .stream(i -> new Gauged(new Confined(i % 3), gauge, open)).setMaxParallelism(2)
                .pipe(i -> gauge.during(() -> jitter(i)))
                .accumulate(List::copyOf)
                .accumulate(Collection::size)
                .collect()
            ;
            var runtime = Flow.createParallel(Concurrency.of(cap), result);

            for (int run = 0; run < 10; run++)
            {
                Assertions.assertEquals(24, runtime.run().get(result));
                Assertions.assertEquals(0, open.get(), "generators were left open");
            }
            Assertions.assertTrue(gauge.max() <= cap, gauge.max() + " at once, above " + cap);
        }
    }

    /**
     * Pauses the calling thread for up to 200µs, half of the time.
     */
    private static <T> T jitter(T value)
    {
        var random = ThreadLocalRandom.current();
        if (random.nextBoolean())
            LockSupport.parkNanos(random.nextLong(200_000));
        return value;
    }

    /**
     * A stream split by interruption, one branch joined to a single value and read by two accumulators, with every
     * actor jittered. Its outputs follow from its two inputs.
     */
    private static final class Shape
    {
        private final List<Node> nodes = new ArrayList<>();

        Shape()
        {
            var factor = Flow.<Integer>from("factor").pipe(ParallelStressTest::jitter);
            var items = Flow.<Integer>from("count")
                .stream(Confined::new).setMaxParallelism(4)
                .pipe(ParallelStressTest::jitter)
            ;
            this.nodes.add(items.interruptIf(i -> i % 2 == 0).accumulate(List::copyOf).collect("odd"));
            var even = items.interruptIf(i -> i % 2 == 1).join(factor, (i, f) -> jitter(i * f));
            this.nodes.add(even.accumulate(c -> c.stream().mapToInt(Integer::intValue).sum()).collect("sum"));
            this.nodes.add(even.accumulate(List::copyOf).collect("even"));
        }

        Node[] nodes()
        {
            return this.nodes.toArray(Node[]::new);
        }

        void check(FlowRuntime runtime, int count, int factor) throws Exception
        {
            Output output = runtime.run(Input.of("count", count).and("factor", factor));

            var odd = IntStream.range(0, count).filter(i -> i % 2 == 1).boxed().toList();
            var even = IntStream.range(0, count).filter(i -> i % 2 == 0).mapToObj(i -> i * factor).toList();
            Assertions.assertEquals(odd, output.get("odd"), "count " + count);
            Assertions.assertEquals(even, output.get("even"), "count " + count + ", factor " + factor);
            Assertions.assertEquals(even.stream().mapToInt(Integer::intValue).sum(), (int) output.get("sum"));
        }
    }

    /**
     * Generates 0 to {@code count - 1}, and throws an {@link Error}, which fails the run as is, if two of its calls
     * overlap. Its fields are plain, as in most generators: the runtime has to hand them from one activation to the next
     * safely.
     */
    private static final class Confined implements Generator<Integer>
    {
        private final int count;
        private final AtomicReference<Thread> inside = new AtomicReference<>();
        private int next;

        Confined(int count)
        {
            this.count = count;
        }

        @Override
        public Next<Integer> next()
        {
            return this.enter(() -> this.next < this.count ? Next.item(jitter(this.next++)) : Next.end());
        }

        private <T> T enter(Supplier<T> call)
        {
            if (!this.inside.compareAndSet(null, Thread.currentThread()))
                throw new AssertionError("a call to the generator overlaps one on " + this.inside.get());
            try {
                return call.get();
            }
            finally {
                this.inside.set(null);
            }
        }
    }

    /**
     * Provides items until it's asked to end, and checks that end() is never called at the same time as next().
     */
    private static final class Endless implements Generator<Integer>, Endable
    {
        private final Confined items = new Confined(Integer.MAX_VALUE);
        private boolean isEnding;

        @Override
        public void end()
        {
            this.isEnding = this.items.enter(() -> true);
        }

        @Override
        public Next<Integer> next()
        {
            return this.isEnding ? Next.stop() : this.items.next();
        }
    }

    /**
     * A generator whose closing takes a while, and is gauged.
     */
    private static final class Gauged implements Generator<Integer>, AutoCloseable
    {
        private final Generator<Integer> generator;
        private final Gauge gauge;
        private final AtomicInteger open;

        Gauged(Generator<Integer> generator, Gauge gauge, AtomicInteger open)
        {
            this.generator = generator;
            this.gauge = gauge;
            this.open = open;
            this.open.incrementAndGet();
        }

        @Override
        public Next<Integer> next() throws Exception
        {
            return this.gauge.during(this.generator::next);
        }

        @Override
        public void close() throws Exception
        {
            this.gauge.during(() -> jitter(this.open.decrementAndGet()));
        }
    }

    /**
     * Counts the callers inside {@link #during}, and remembers the highest count.
     */
    private static final class Gauge
    {
        private final AtomicInteger current = new AtomicInteger();
        private final AtomicInteger max = new AtomicInteger();

        <T> T during(Callable<T> action) throws Exception
        {
            this.max.accumulateAndGet(this.current.incrementAndGet(), Math::max);
            try {
                return action.call();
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
}
