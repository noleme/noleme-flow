package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.BiFunction;
import java.util.stream.IntStream;

import static com.noleme.flow.interruption.InterruptionException.interrupt;

/**
 * Streams whose items have a key: those with the same one go through the stream in order.
 */
class KeyedStreamContractTest
{
    private static final List<Integer> ITEMS = IntStream.range(0, 200).boxed().toList();

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testEachKeyStaysInOrder(Runtimes runtime) throws Exception
    {
        Map<Integer, List<Integer>> written = new ConcurrentHashMap<>();
        var sink = Flow.stream(() -> new IterableGenerator<>(ITEMS)).setMaxParallelism(8, i -> i % 5)
            .pipe(KeyedStreamContractTest::jitter)
            .pipe(KeyedStreamContractTest::jitter)
            .sink(i -> written.computeIfAbsent(i % 5, _ -> new CopyOnWriteArrayList<>()).add(i))
        ;
        runtime.run(sink);

        for (int key = 0; key < 5; key++)
            Assertions.assertEquals(IntStream.iterate(key, i -> i < 200, i -> i + 5).boxed().toList(), written.get(key));
    }

    /* One that waits for another stream lets the next ones tell their times, but they don't overtake it, even if what they need comes first */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testEachKeyStaysInOrderThroughAWait(Runtimes runtime) throws Exception
    {
        var lateness = Watermarks.bounded(Duration.ofSeconds(20));
        for (boolean isInOrder : List.of(true, false))
        {
            for (boolean isWait : List.of(true, false))
            {
                Map<Integer, List<Integer>> written = new ConcurrentHashMap<>();
                var others = Flow.stream(() -> new IterableGenerator<>(ITEMS)).timed(i -> Instant.ofEpochSecond(i), lateness);
                var items = Flow.stream(() -> new IterableGenerator<>(ITEMS)).setMaxParallelism(8, i -> i % 3)
                    .timed(i -> Instant.ofEpochSecond(isInOrder ? i : i - i * 7 % 20), lateness)
                    .pipe(KeyedStreamContractTest::jitter)
                ;
                var waited = isWait ? items.waitFor(Window.after(Duration.ofSeconds(5), others)) : items.join(Window.latest(others), (i, _) -> i);
                /* A second wait, after which they're in order too */
                runtime.run(waited.pipe(KeyedStreamContractTest::jitter).join(Window.before(Duration.ofSeconds(3), others).latest().on(i -> i % 2, i -> i % 2), (i, _) -> i)
                    .sink(i -> written.computeIfAbsent(i % 3, _ -> new CopyOnWriteArrayList<>()).add(i)));

                for (int key = 0; key < 3; key++)
                    Assertions.assertEquals(IntStream.iterate(key, i -> i < 200, i -> i + 3).boxed().toList(), written.get(key));
            }
        }
    }

    /* Some items are left out before the step where the others wait, and still go on after it: they don't go around those that wait */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAnItemDoesntGoAroundAWait(Runtimes runtime) throws Exception
    {
        /* Each makes items wait, then goes on with all of them */
        Map<String, BiFunction<FlowOut<Integer>, Window.OfValues<Integer>, FlowOut<Integer>>> flows = Map.of(
            "or", (items, window) -> items.interruptIf(i -> i % 4 == 1).waitFor(window).or(items),
            "orElse", (items, window) -> items.interruptIf(i -> i % 4 == 1).waitFor(window).pipe(_ -> 0).orElse(() -> 0).join(items, Integer::sum),
            "accumulate", (items, window) -> items.interruptIf(i -> i % 4 == 1).waitFor(window).stream(i -> new IterableGenerator<>(List.of(i))).accumulate(_ -> 0).join(items, Integer::sum),
            "waitFor", (items, window) -> items.waitFor(items.interruptIf(i -> i % 4 == 1).waitFor(window).stream(i -> new IterableGenerator<>(List.of(i)))),
            "nested", (items, window) -> items.interruptIf(i -> i % 4 == 1).waitFor(window).or(items.stream(i -> new IterableGenerator<>(List.of(i))))
        );
        for (var flow : flows.entrySet())
            assertKeysInOrder(runtime, flow.getKey(), Instant::ofEpochSecond, flow.getValue());
    }

    /* It relates to nothing, but still comes after those before it */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAnItemWithoutATimeDoesntGoAroundAWait(Runtimes runtime) throws Exception
    {
        Transformer<Integer, Instant> time = i -> {
            if (i % 4 == 1)
                throw interrupt();
            return Instant.ofEpochSecond(i);
        };

        assertKeysInOrder(runtime, "before the wait", time, (items, window) -> items.pipe(_ -> 0).orElse(() -> 0).waitFor(window));
        /* Times are told out of turn, so it's left out before those that come first get to the wait */
        assertKeysInOrder(runtime, "after the wait", time, (items, window) -> items.pipe(KeyedStreamContractTest::jitter).waitFor(window).pipe(_ -> 0).orElse(() -> 0));
    }

    /* The first one waits for what this run doesn't bring: it's left to the next run, and doesn't keep the second one */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAnItemLeftToTheNextRunKeepsNoOther(Runtimes runtime) throws Exception
    {
        var lateness = Watermarks.bounded(Duration.ofSeconds(20));
        var done = new CopyOnWriteArrayList<Integer>();
        var others = new IterableGenerator<>(List.of(30));
        var stopped = Flow.stream(() -> () -> {
            var next = others.next();
            return next instanceof Next.End<Integer> ? Next.stop() : next;
        }).timed(i -> Instant.ofEpochSecond(i), Watermarks.bounded(Duration.ZERO));
        var items = new IterableGenerator<>(List.of(40, 25, 41, 26));
        var sink = Flow.stream(() -> () -> switch (items.next()) {
                case Next.Item<Integer>(var i, _) -> Next.item(i).onDone(() -> done.add(i));
                case Next<Integer> next -> next;
            })
            .setMaxParallelism(4, _ -> "one").timed(i -> Instant.ofEpochSecond(i), lateness)
            .waitFor(Window.before(Duration.ofSeconds(5), stopped))
            .sink(_ -> {})
        ;
        runtime.run(sink);

        Assertions.assertEquals(List.of(25, 26), done);
    }

    /* The next ones don't wait for it at the steps it won't get to */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAnItemGoesOnAfterOneLeftToTheNextRun(Runtimes runtime) throws Exception
    {
        var written = new CopyOnWriteArrayList<Integer>();
        int[] next = { 0 };
        var stopped = Flow.<Integer>stream(() -> () -> next[0] <= 5 ? Next.item(next[0]++) : Next.stop()).timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO));
        var others = Flow.stream(() -> new IterableGenerator<>(ITEMS)).timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO));
        var items = Flow.stream(() -> new IterableGenerator<>(ITEMS.subList(0, 20))).setMaxParallelism(4, _ -> "one").timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO));
        var sink = items
            .interruptIf(i -> i % 4 == 1)
            .waitFor(Window.before(Duration.ofSeconds(1), stopped))
            .or(items)
            .waitFor(Window.before(Duration.ofSeconds(1), others))
            .sink(written::add)
        ;

        runtime.run(sink);

        Assertions.assertEquals(List.of(0, 1, 2, 3, 4, 5, 9, 13, 17), written);
    }

    /* Each instance of a stream within another has keys of its own */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testKeysOfNestedStreams(Runtimes runtime) throws Exception
    {
        Map<Integer, List<Integer>> written = new ConcurrentHashMap<>();
        var sink = Flow.stream(() -> new IterableGenerator<>(List.of(0, 1, 2))).setMaxParallelism(3)
            .stream(outer -> new IterableGenerator<>(IntStream.range(0, 30).mapToObj(i -> outer * 100 + i).toList())).setMaxParallelism(4, i -> i % 2)
            .pipe(KeyedStreamContractTest::jitter)
            .sink(i -> written.computeIfAbsent(i / 100 * 2 + i % 2, _ -> new CopyOnWriteArrayList<>()).add(i))
        ;
        runtime.run(sink);

        Assertions.assertEquals(6, written.size());
        written.values().forEach(items -> Assertions.assertEquals(items.stream().sorted().toList(), items));
        Assertions.assertEquals(90, written.values().stream().mapToInt(List::size).sum());
    }

    /* An item without a key is no reason to keep another one waiting, nor to fail */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testItemsWithoutAKey(Runtimes runtime) throws Exception
    {
        var result = Flow.stream(() -> new IterableGenerator<>(ITEMS)).setMaxParallelism(4, _ -> null).pipe(i -> i).accumulate(List::copyOf).collect();

        Assertions.assertEquals(ITEMS, runtime.run(result).get(result));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAKeyThatFailsFailsTheRun(Runtimes runtime)
    {
        assertFails(runtime, _ -> { throw new IllegalArgumentException("no key"); }, "no key");
        assertFails(runtime, i -> new byte[]{ i.byteValue() }, "can't be an array");
        /* From the generator, it would end the stream without a word */
        assertFails(runtime, _ -> { throw interrupt(); }, "can't interrupt");
    }

    /**
     * @param flow what the items go through, given a window of a stream that makes them wait
     */
    private static void assertKeysInOrder(Runtimes runtime, String name, Transformer<Integer, Instant> time, BiFunction<FlowOut<Integer>, Window.OfValues<Integer>, FlowOut<Integer>> flow) throws Exception
    {
        Map<Integer, List<Integer>> written = new ConcurrentHashMap<>();
        var others = Flow.stream(() -> new IterableGenerator<>(ITEMS)).timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO));
        var items = Flow.stream(() -> new IterableGenerator<>(ITEMS)).setMaxParallelism(8, i -> i % 3);
        var timed = items.timed(time, Watermarks.bounded(Duration.ZERO));
        var sink = flow.apply(timed, Window.after(Duration.ofSeconds(5), others))
            .join(items, (_, i) -> i)
            .pipe(KeyedStreamContractTest::jitter)
            .sink(i -> written.computeIfAbsent(i % 3, _ -> new CopyOnWriteArrayList<>()).add(i))
        ;

        runtime.run(sink);

        for (int key = 0; key < 3; key++)
            Assertions.assertEquals(IntStream.iterate(key, i -> i < 200, i -> i + 3).boxed().toList(), written.get(key), name);
    }

    private static void assertFails(Runtimes runtime, Transformer<Integer, Object> key, String message)
    {
        var sink = Flow.stream(() -> new IterableGenerator<>(ITEMS)).setMaxParallelism(4, key).sink(_ -> {});
        var failure = Assertions.assertThrows(RunException.class, () -> runtime.run(sink));

        Throwable cause = failure;
        while (cause.getCause() != null && !String.valueOf(cause.getMessage()).contains(message))
            cause = cause.getCause();
        Assertions.assertTrue(String.valueOf(cause.getMessage()).contains(message), () -> "expected \"" + message + "\" in " + failure);
    }

    private static int jitter(int i) throws InterruptedException
    {
        if (i % 7 == 0)
            Thread.sleep(ThreadLocalRandom.current().nextInt(3));
        return i;
    }
}
