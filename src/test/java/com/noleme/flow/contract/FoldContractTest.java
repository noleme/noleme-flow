package com.noleme.flow.contract;

import com.noleme.flow.Concurrency;
import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.ParallelOptions;
import com.noleme.flow.PipelineOptions;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.actor.generator.Rewindable;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.Output;
import com.noleme.flow.listener.FlowEvent;
import com.noleme.flow.listener.FlowListener;
import com.noleme.flow.node.Node;
import com.noleme.flow.stream.StreamAccumulator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.StringReader;
import java.lang.ref.WeakReference;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.noleme.flow.interruption.InterruptionException.interrupt;

/**
 * Accumulating a stream item by item, with what it starts with and a function that adds an item to it.
 */
@Timeout(60)
class FoldContractTest
{
    /* Around the size of a batch, and far from it */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testItemsComeInOrder(Runtimes runtime) throws Exception
    {
        for (int items : List.of(0, 1, 15, 16, 17, 33, 500))
        {
            for (int parallelism : List.of(1, 3, 40))
            {
                var numbers = Flow.stream(() -> new IterableGenerator<>(range(items))).setMaxParallelism(parallelism)
                    .pipe(FoldContractTest::slowly)
                    .interruptIf(i -> i % 7 == 3)
                ;
                var one = listed(numbers).collect();
                var whole = numbers.accumulate(List::copyOf).collect();

                var output = runtime.run(one, whole);

                Assertions.assertEquals(range(items).stream().filter(i -> i % 7 != 3).toList(), output.get(one), items + " items, " + parallelism + " at once");
                Assertions.assertEquals(output.get(whole), output.get(one));
            }
        }
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWithoutAnItemItGivesWhatItStartsWith(Runtimes runtime) throws Exception
    {
        var empty = Flow.stream(() -> new IterableGenerator<>(List.<Integer>of())).accumulate(() -> 42, Integer::sum).collect();
        var skipped = Flow.stream(() -> new IterableGenerator<>(range(20))).interruptIf(_ -> true).accumulate(() -> 42, Integer::sum).collect();
        var never = Flow.from(() -> range(20)).interruptIf(_ -> true).stream(IterableGenerator::new).accumulate(() -> 42, Integer::sum).collect();

        var output = runtime.run(empty, skipped, never);

        Assertions.assertEquals(List.of(42, 42, 42), List.of(output.get(empty), output.get(skipped), output.get(never)));
    }

    /* Each one starts from its own, at each level */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamsWithinStreams(Runtimes runtime) throws Exception
    {
        var starts = new AtomicInteger();
        var sums = Flow.stream(() -> new IterableGenerator<>(range(30))).setMaxParallelism(4)
            .stream(i -> new IterableGenerator<>(range(i))).setMaxParallelism(3)
            .pipe(FoldContractTest::slowly)
            .accumulate(() -> new int[] { starts.getAndIncrement(), 0 }, (sum, i) -> {
                sum[1] += i;
                return sum;
            })
            .pipe(sum -> sum[1])
        ;
        var all = listed(sums).collect();

        Assertions.assertEquals(range(30).stream().map(i -> i * (i - 1) / 2).toList(), runtime.run(all).get(all));
        Assertions.assertEquals(30, starts.get());
    }

    /* What it adds to belongs to one run */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testRunsShareNothing(Runtimes runtime) throws Exception
    {
        var key = Input.key(Integer.class);
        var totals = Flow.from(key).stream(n -> new IterableGenerator<>(range(n))).setMaxParallelism(2)
            .accumulate(HashMap<Integer, Integer>::new, (byDigit, i) -> {
                byDigit.merge(i % 10, i, Integer::sum);
                return byDigit;
            })
            .collect()
        ;
        var flow = runtime.compile(totals);

        List<Future<Object>> runs = new ArrayList<>();
        try (var callers = Executors.newFixedThreadPool(4)) {
            for (int run = 0; run < 12; run++)
            {
                int items = 40 * run;
                runs.add(callers.submit(() -> flow.run(Input.of(key, items)).get(totals)));
            }
        }
        for (int run = 0; run < 12; run++)
            Assertions.assertEquals(range(40 * run).stream().collect(Collectors.groupingBy(i -> i % 10, Collectors.summingInt(i -> i))), runs.get(run).get());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testSeveralOnTheSameStep(Runtimes runtime) throws Exception
    {
        var numbers = Flow.stream(() -> new IterableGenerator<>(range(100))).setMaxParallelism(5).pipe(FoldContractTest::slowly);
        var sum = numbers.accumulate(() -> 0, Integer::sum).collect();
        var largest = numbers.accumulate(() -> -1, Math::max).collect();
        var count = numbers.accumulate(Collection::size).collect();
        /* On a step before it, and one that nobody reads */
        var after = new AtomicInteger();
        var squares = numbers.pipe(i -> i * i).accumulate(() -> 0, Integer::sum).collect();
        numbers.accumulate(() -> 0, (n, _) -> after.accumulateAndGet(n + 1, Math::max));

        var output = runtime.run(sum, largest, count, squares);

        Assertions.assertEquals(List.of(4950, 99, 100, 328350), List.of(output.get(sum), output.get(largest), output.get(count), output.get(squares)));
        Assertions.assertEquals(100, after.get());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testNulls(Runtimes runtime) throws Exception
    {
        var last = Flow.stream(() -> new IterableGenerator<>(range(40))).pipe(i -> i % 2 == 0 ? null : i)
            .<Integer>accumulate(() -> null, (_, i) -> i)
            .pipe(String::valueOf).collect()
        ;
        var nulls = Flow.stream(() -> new IterableGenerator<>(range(41))).pipe(i -> i % 2 == 0 ? null : i)
            .accumulate(() -> 0, (n, i) -> i == null ? n + 1 : n).collect()
        ;

        var output = runtime.run(last, nulls);

        Assertions.assertEquals("39", output.get(last));
        Assertions.assertEquals(21, output.get(nulls));
    }

    /* It may modify what it adds to: nothing else runs it meanwhile, nor sees that before the end */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testOneItemAtATime(Runtimes runtime) throws Exception
    {
        var isAdding = new AtomicBoolean();
        var threads = Collections.newSetFromMap(new ConcurrentHashMap<Thread, Boolean>());
        var sum = Flow.stream(() -> new IterableGenerator<>(range(300))).setMaxParallelism(20)
            .pipe(FoldContractTest::slowly)
            .accumulate(() -> new int[1], (total, i) -> {
                Assertions.assertFalse(isAdding.getAndSet(true), "two items at once");
                threads.add(Thread.currentThread());
                total[0] += i;
                if (i % 50 == 0)
                    Thread.sleep(1);
                isAdding.set(false);
                return total;
            })
            .pipe(total -> total[0]).collect()
        ;

        Assertions.assertEquals(44850, runtime.run(sum).get(sum));
        /* It's an actor as any other: the parallel runtime's own thread never runs it */
        Assertions.assertEquals(!runtime.isParallel(), threads.contains(Thread.currentThread()));
    }

    /* Which leaves out that item, as anywhere else in a stream: 10 and 30 out of 10, 20 and 30 */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAnInterruptionLeavesTheItemOut(Runtimes runtime) throws Exception
    {
        var sum = Flow.stream(() -> new IterableGenerator<>(List.of(10, 20, 30))).setMaxParallelism(2)
            .accumulate(() -> 0, (total, i) -> {
                if (i == 20)
                    throw interrupt();
                return total + i;
            })
            .collect()
        ;
        var none = Flow.stream(() -> new IterableGenerator<>(range(40))).<Integer>accumulate(() -> 7, (_, _) -> { throw interrupt(); }).collect();

        var output = runtime.run(sum, none);

        Assertions.assertEquals(40, output.get(sum));
        Assertions.assertEquals(7, output.get(none));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWhatItStartsWithCantInterrupt(Runtimes runtime)
    {
        var sum = Flow.stream(() -> new IterableGenerator<>(range(3))).<Integer>accumulate(() -> { throw interrupt(); }, Integer::sum).collect();

        var failure = Assertions.assertThrows(RunException.class, () -> runtime.run(sum));

        Assertions.assertTrue(failure.getCause().getMessage().contains("interruptIf goes after it"), failure.getCause().getMessage());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAFailureStopsTheRun(Runtimes runtime)
    {
        for (int failing : List.of(0, 5, 40, 99))
        {
            var boom = new Exception("boom");
            var added = Collections.synchronizedList(new ArrayList<Integer>());
            var sum = Flow.stream(() -> new IterableGenerator<>(range(100))).setMaxParallelism(3)
                .accumulate(() -> 0, (total, i) -> {
                    if (i == failing)
                        throw boom;
                    added.add(i);
                    return total + i;
                }).name("total")
                .collect()
            ;

            var failure = Assertions.assertThrows(RunException.class, () -> runtime.run(sum));

            Assertions.assertSame(boom, failure.getCause());
            Assertions.assertTrue(failure.getMessage().contains("total"), failure.getMessage());
            Assertions.assertEquals(range(failing), added, "nothing is added after a failure");
        }

        var boom = new Exception("boom");
        var never = Flow.stream(() -> new IterableGenerator<>(range(3))).<Integer>accumulate(() -> { throw boom; }, Integer::sum).collect();
        Assertions.assertSame(boom, Assertions.assertThrows(RunException.class, () -> runtime.run(never)).getCause());
    }

    /* The rest of a batch isn't added for nothing */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAFailureElsewhereStopsIt(Runtimes runtime)
    {
        if (!runtime.isParallel())
            return;
        var isAdding = new CountDownLatch(1);
        var added = new AtomicInteger();
        var slow = Flow.stream(() -> new IterableGenerator<>(range(1000)))
            .accumulate(() -> 0, (total, i) -> {
                added.incrementAndGet();
                isAdding.countDown();
                /* Not interruptible: only what comes in between can stop it */
                long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(20);
                while (System.nanoTime() < end)
                    Thread.onSpinWait();
                return total + i;
            })
            .collect()
        ;
        var failing = Flow.from(() -> {
            isAdding.await();
            throw new Exception("boom");
        }).collect();

        Assertions.assertThrows(RunException.class, () -> runtime.run(slow, failing));

        Assertions.assertTrue(added.get() < 16, added + " items were added");
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAnErrorEndsTheRun(Runtimes runtime)
    {
        var sum = Flow.stream(() -> new IterableGenerator<>(range(50))).<Integer>accumulate(() -> 0, (_, _) -> { throw new AssertionError("boom"); }).collect();

        var thrown = Assertions.assertThrows(Throwable.class, () -> runtime.run(sum));

        Assertions.assertTrue(Stream.iterate(thrown, Objects::nonNull, Throwable::getCause).anyMatch(cause -> "boom".equals(cause.getMessage())), thrown.toString());
    }

    /* A sum that isn't there yet acknowledges nothing: its items are done with the run, or with the item they were summed in */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testItemsAreDoneOnceTheSumIs(Runtimes runtime) throws Exception
    {
        var done = new AtomicInteger();
        var doneBefore = new AtomicInteger(-1);
        var sum = Flow.stream(() -> acknowledged(100, done)).setMaxParallelism(3).accumulate(() -> 0, Integer::sum);
        var read = sum.sink(_ -> doneBefore.set(done.get()));

        runtime.run(read);

        Assertions.assertEquals(0, doneBefore.get());
        Assertions.assertEquals(100, done.get());

        /* And never, if the run fails */
        done.set(0);
        var failing = Flow.stream(() -> acknowledged(100, done)).accumulate(() -> 0, Integer::sum).sink(_ -> { throw new Exception("boom"); });
        Assertions.assertThrows(RunException.class, () -> runtime.run(failing));
        Assertions.assertEquals(0, done.get());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testItemsCantCountTwice(Runtimes runtime)
    {
        var sum = Flow.stream(StartingOver::new).accumulate(() -> 0, Integer::sum).collect();

        var failure = Assertions.assertThrows(RunException.class, () -> runtime.run(sum));

        Assertions.assertTrue(failure.getCause().getMessage().contains("items would count twice"), failure.getCause().getMessage());
    }

    /* It would be closed with its item, and may be read later */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWhatAnItemOpensCantBeAdded(Runtimes runtime)
    {
        var readers = Flow.stream(() -> new IterableGenerator<>(range(3))).open(i -> new StringReader("" + i)).accumulate(() -> 0, (n, _) -> n + 1).collect();

        Assertions.assertThrows(CompilationException.class, () -> runtime.compile(readers));
    }

    /* The items that wait for another stream are over after others, and still come in order */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testItemsThatWaitForAnotherStream(Runtimes runtime) throws Exception
    {
        var numbers = timed(60, 4);
        var others = timed(60, 1);
        /* The even ones don't wait */
        var all = listed(numbers.interruptIf(i -> i % 2 == 0)
            .waitFor(Window.after(Duration.ofSeconds(5), others))
            .or(numbers)
        ).collect();
        var counted = others.accumulate(() -> 0, (n, _) -> n + 1).collect();

        var output = runtime.run(all, counted);

        Assertions.assertEquals(range(60), output.get(all));
        Assertions.assertEquals(60, output.get(counted));
    }

    /* Two streams that hold each other back, whose accumulations are slow: neither may wait for the other's */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testRelatedStreamsWithSlowAccumulations(Runtimes runtime) throws Exception
    {
        var left = timed(120, 2);
        var right = timed(120, 2);
        var matches = left.join(Window.within(Duration.ZERO, right).on(i -> i, i -> i), Integer::sum).accumulate(() -> 0, FoldContractTest::addSlowly).collect();
        var lefts = left.accumulate(() -> 0, FoldContractTest::addSlowly).collect();
        var rights = right.accumulate(() -> 0, FoldContractTest::addSlowly).collect();

        var output = runtime.run(matches, lefts, rights);

        Assertions.assertEquals(List.of(14280, 7140, 7140), List.of(output.get(matches), output.get(lefts), output.get(rights)));
    }

    /* A listener is told of each item, and not of what it starts with */
    @ParameterizedTest(name = "parallel: {0}")
    @ValueSource(booleans = { false, true })
    void testAListenerIsToldOfEachItem(boolean isParallel) throws Exception
    {
        Map<FlowEvent.Ending, Integer> endings = new ConcurrentHashMap<>();
        FlowListener listener = event -> {
            if (event instanceof FlowEvent.StepRan(_, var step, _, _, var ending, _) && step.name().filter("total"::equals).isPresent())
                endings.merge(ending, 1, Integer::sum);
        };
        var sum = Flow.stream(() -> new IterableGenerator<>(range(50))).setMaxParallelism(3).accumulate(() -> 0, (total, i) -> {
            if (i % 10 == 0)
                throw interrupt();
            return total + i;
        }).name("total").collect();

        run(isParallel, 4, listener, sum);
        Assertions.assertEquals(Map.of(FlowEvent.Ending.COMPLETED, 45, FlowEvent.Ending.INTERRUPTED, 5), endings);

        /* Unless that fails, which ends the run */
        endings.clear();
        var failing = Flow.stream(() -> new IterableGenerator<>(range(50))).<Integer>accumulate(() -> { throw new Exception("boom"); }, Integer::sum).name("total").collect();
        Assertions.assertThrows(RunException.class, () -> run(isParallel, 4, listener, failing));
        Assertions.assertEquals(Map.of(FlowEvent.Ending.FAILED, 1), endings);
    }

    /* The point of it: what is held doesn't grow with the stream, even if adding is what takes time */
    @ParameterizedTest(name = "parallel: {0}")
    @ValueSource(booleans = { false, true })
    void testFewValuesAreHeld(boolean isParallel) throws Exception
    {
        for (int parallelism : List.of(1, 8))
        {
            var most = new AtomicInteger();
            FlowListener listener = event -> {
                int held = event.run().steps().stream().mapToInt(step -> Math.toIntExact(event.run().state(step).values())).sum();
                most.accumulateAndGet(held, Math::max);
            };
            var slow = Flow.stream(() -> new IterableGenerator<>(range(1500))).setMaxParallelism(parallelism).accumulate(() -> 0, FoldContractTest::addSlowly).collect();

            Assertions.assertEquals(1124250, run(isParallel, 64, listener, slow).get(slow));
            /* A batch that is added isn't held by the run any more. The others: as many as may wait, and those that were open */
            int expected = isParallel ? 16 + 2 * parallelism : 1;
            Assertions.assertTrue(most.get() <= expected, most + " values were held, for " + parallelism + " items at once");
        }
    }

    /* Neither do the sums of the streams within a stream, once their item is over */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testNothingIsLeftOfAnItem(Runtimes runtime) throws Exception
    {
        Queue<WeakReference<Object>> sums = new ConcurrentLinkedQueue<>();
        var left = new AtomicLong();
        var last = sums(Flow.stream(() -> new IterableGenerator<>(range(6))).stream(_ -> new IterableGenerator<>(range(40))), sums)
            .sink(_ -> {
                if (sums.size() == 6)
                    left.set(left(sums));
            })
        ;

        runtime.run(last);

        Assertions.assertEquals(6, sums.size());
        Assertions.assertEquals(0, left.get());
    }

    /* Nor of one that waits for a stream that stops, along with the last of its own items: it's left to another run */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testNothingIsLeftOfAnItemThatGoesNoFurther(Runtimes runtime) throws Exception
    {
        Queue<WeakReference<Object>> sums = new ConcurrentLinkedQueue<>();
        var left = new AtomicLong();
        var inOrder = Watermarks.bounded(Duration.ZERO);
        var items = Flow.stream(() -> new IterableGenerator<>(range(6))).timed(Instant::ofEpochSecond, inOrder);
        var waited = items.waitFor(Window.after(Duration.ZERO, Flow.<Integer>stream(() -> Next::stop).timed(Instant::ofEpochSecond, inOrder)));
        var own = items.stream(_ -> new IterableGenerator<>(range(40)));
        var sum = sums(own.interruptIf(i -> i == 39).or(own.interruptIf(i -> i < 39).join(waited, (i, _) -> i)), sums)
            .sink(_ -> { throw new AssertionError("without its last item"); })
        ;
        var last = items.sink(i -> {
            if (i == 5)
                left.set(left(sums));
        });

        runtime.run(sum, last);

        Assertions.assertEquals(0, left.get());
    }

    private static FlowOut<Integer> sums(FlowOut<Integer> items, Queue<WeakReference<Object>> sums)
    {
        return items
            .accumulate(() -> {
                var sum = new int[1];
                sums.add(new WeakReference<>(sum));
                return sum;
            }, (sum, i) -> {
                sum[0] += i;
                return sum;
            })
            .pipe(sum -> sum[0])
        ;
    }

    /**
     * @return how many of the first ones, which no thread has just left, are still in memory. A collector may take several calls
     */
    private static long left(Queue<WeakReference<Object>> sums)
    {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        long left;
        do {
            System.gc();
            left = sums.stream().limit(3).filter(sum -> sum.get() != null).count();
        }
        while (left > 0 && System.nanoTime() < end);
        return left;
    }

    /* Whichever of a source or an accumulation is slower, the stream goes on while it adds */
    @Test
    void testAddingDoesNotStopTheStream() throws Exception
    {
        var read = new AtomicInteger();
        var readWhileAdding = new AtomicInteger();
        var sum = Flow.stream(() -> new IterableGenerator<>(range(40))).pipe(i -> {
            read.incrementAndGet();
            return i;
        }).accumulate(() -> 0, (total, i) -> {
            /* The first batch waits for items that come after it */
            while (read.get() < 30)
                Thread.sleep(1);
            readWhileAdding.compareAndSet(0, read.get());
            return total + i;
        }).collect();

        Assertions.assertEquals(780, Flow.createParallel(Concurrency.of(2), sum).run().get(sum));
        Assertions.assertTrue(readWhileAdding.get() >= 30);
    }

    private static Output run(boolean isParallel, int concurrency, FlowListener listener, Node node) throws Exception
    {
        var runtime = isParallel
            ? Flow.createParallel(ParallelOptions.of(Concurrency.of(concurrency)).withListener(listener), node)
            : Flow.createPipeline(new PipelineOptions().withListener(listener), node)
        ;
        return runtime.run();
    }

    private static <T> StreamAccumulator<T, List<T>> listed(FlowOut<T> node)
    {
        return node.accumulate(ArrayList::new, (all, item) -> {
            all.add(item);
            return all;
        });
    }

    private static int addSlowly(int total, int item) throws InterruptedException
    {
        if (item % 8 == 0)
            Thread.sleep(1);
        return total + item;
    }

    /* Items are over in any order */
    private static int slowly(int item) throws InterruptedException
    {
        if (item % 5 == 0)
            Thread.sleep(ThreadLocalRandom.current().nextInt(3));
        return item;
    }

    /* An item every second */
    private static FlowOut<Integer> timed(int items, int parallelism)
    {
        return Flow.stream(() -> new IterableGenerator<>(range(items))).setMaxParallelism(parallelism).timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO));
    }

    private static Generator<Integer> acknowledged(int items, AtomicInteger done)
    {
        var next = new AtomicInteger();
        return () -> next.get() < items ? Next.item(next.getAndIncrement()).onDone(done::incrementAndGet) : Next.end();
    }

    private static List<Integer> range(int items)
    {
        return IntStream.range(0, items).boxed().toList();
    }

    private static final class StartingOver implements Generator<Integer>, Rewindable
    {
        @Override
        public Next<Integer> next()
        {
            return Next.item(1);
        }

        @Override
        public void rewind() {}
    }
}
