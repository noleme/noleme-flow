package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.actor.extractor.Extractor;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static com.noleme.flow.interruption.InterruptionException.interrupt;

/**
 * A node that was skipped doesn't have to take what follows with it: {@code orElse} and {@code or} go on with another value.
 */
class GoingOnContractTest
{
    private static final Duration TEN_SECONDS = Duration.ofSeconds(10);
    private static final Watermarks IN_ORDER = Watermarks.bounded(Duration.ZERO);

    private final AtomicInteger fallbacks = new AtomicInteger();

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testTheFallbackOnlyRunsIfItsNeeded(Runtimes runtime) throws Exception
    {
        Assertions.assertEquals(Optional.of(1), result(runtime, Flow.from(() -> 1).orElse(this.fallback(9))));
        Assertions.assertEquals(0, this.fallbacks.get());

        Assertions.assertEquals(Optional.of(9), result(runtime, Flow.from(() -> 1).interrupt().orElse(this.fallback(9))));
        Assertions.assertEquals(1, this.fallbacks.get());
    }

    /* The steps in between know nothing of it, and what comes after goes on as usual */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWhatWasSkippedMayBeFarAbove(Runtimes runtime) throws Exception
    {
        var skipped = Flow.from(() -> 1).interrupt();
        var ready = Flow.from(() -> 2);

        Assertions.assertEquals(Optional.of(90), result(runtime, skipped.pipe(i -> i + 1).pipe(i -> i + 1).orElse(this.fallback(9)).pipe(i -> i * 10)));
        Assertions.assertEquals(Optional.of(9), result(runtime, ready.join(skipped, Integer::sum).orElse(this.fallback(9))));
        Assertions.assertEquals(Optional.of(9), result(runtime, ready.waitFor(skipped).orElse(this.fallback(9))));
        Assertions.assertEquals(Optional.of(11), result(runtime, ready.join(skipped.orElse(this.fallback(9)), Integer::sum)));
        Assertions.assertEquals(Optional.of(2), result(runtime, ready.waitFor(skipped.orElse(this.fallback(9)))));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testANullIsntASkip(Runtimes runtime) throws Exception
    {
        var orElse = Flow.<Integer>from(() -> null).orElse(this.fallback(9)).pipe(i -> i == null ? "null" : "not null").collect();
        var or = Flow.<Integer>from(() -> null).or(Flow.from(() -> 9)).pipe(i -> i == null ? "null" : "not null").collect();
        var nothing = Flow.from(() -> 1).interrupt().orElse(() -> null).pipe(i -> i == null ? "null" : "not null").collect();

        var output = runtime.run(orElse, or, nothing);

        Assertions.assertEquals(List.of("null", "null", "null"), List.of(output.get(orElse), output.get(or), output.get(nothing)));
        Assertions.assertEquals(0, this.fallbacks.get());
    }

    /* The fallback is an actor as any other */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAFallbackThatHasNothingEither(Runtimes runtime) throws Exception
    {
        Extractor<Integer> failing = () -> { throw new IOException("no backup"); };

        var error = Assertions.assertThrows(RunException.class, () -> runtime.run(skipped().orElse(failing)));
        Assertions.assertInstanceOf(IOException.class, error.getCause());

        Assertions.assertEquals(Optional.empty(), result(runtime, skipped().orElse(() -> { throw interrupt(); }).pipe(i -> i + 1)));
        Assertions.assertEquals(Optional.empty(), result(runtime, skipped().orElse(failing).nonFatal().pipe(i -> i + 1)));
        Assertions.assertEquals(Optional.of(9), result(runtime, skipped().orElse(failing).nonFatal().orElse(this.fallback(9))));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAFailureStillFailsTheRun(Runtimes runtime) throws Exception
    {
        Extractor<Integer> failing = () -> { throw new IOException("unreachable"); };

        Assertions.assertThrows(RunException.class, () -> runtime.run(Flow.from(failing).orElse(this.fallback(9))));
        Assertions.assertThrows(RunException.class, () -> runtime.run(Flow.from(failing).or(Flow.from(() -> 9))));
        Assertions.assertEquals(0, this.fallbacks.get());

        Assertions.assertEquals(Optional.of(9), result(runtime, Flow.from(failing).nonFatal().orElse(this.fallback(9))));
    }

    /* The first one is taken even if the other is there long before */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testTheFirstOfTwo(Runtimes runtime) throws Exception
    {
        var slow = Flow.from(() -> { Thread.sleep(20); return 1; });
        var skipped = Flow.from(() -> 0).interrupt();
        var ran = new AtomicInteger();
        var other = Flow.from(() -> { ran.incrementAndGet(); return 2; });

        Assertions.assertEquals(Optional.of(1), result(runtime, slow.or(other)));
        Assertions.assertEquals(1, ran.get());
        Assertions.assertEquals(Optional.of(1), result(runtime, slow.or(skipped)));
        Assertions.assertEquals(Optional.of(2), result(runtime, skipped.or(other)));
        Assertions.assertEquals(Optional.empty(), result(runtime, skipped.or(skipped.pipe(i -> i + 1)).pipe(i -> i + 1)));
        Assertions.assertEquals(Optional.of(3), result(runtime, skipped.or(skipped).or(Flow.from(() -> 3))));
        Assertions.assertEquals(Optional.of(1), result(runtime, slow.or(slow)));
    }

    /* If, else, then go on */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testBranchesThatComeBackTogether(Runtimes runtime) throws Exception
    {
        var numbers = Flow.from(() -> List.of(1, 2, 3, 4)).stream(IterableGenerator::new).setMaxParallelism(2);
        var even = numbers.interruptIf(i -> i % 2 != 0).pipe(i -> "even " + i);
        var odd = numbers.interruptIf(i -> i % 2 == 0).pipe(i -> "odd " + i);
        var all = even.or(odd).accumulate(List::copyOf).collect();

        Assertions.assertEquals(List.of("odd 1", "even 2", "odd 3", "even 4"), runtime.run(all).get(all));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testItGoesItemByItem(Runtimes runtime) throws Exception
    {
        var numbers = Flow.from(() -> List.of(1, 2, 3)).stream(IterableGenerator::new).setMaxParallelism(2);
        var others = numbers.interruptIf(i -> i == 2);
        var once = Flow.from(() -> 50);
        var skipped = once.interrupt();

        Assertions.assertEquals(List.of(1, 9, 3), streamed(runtime, others.pipe(i -> i).orElse(this.fallback(9))));
        Assertions.assertEquals(1, this.fallbacks.get());
        /* One side runs once, for every item */
        Assertions.assertEquals(List.of(1, 50, 3), streamed(runtime, others.or(once)));
        Assertions.assertEquals(List.of(50, 50, 50), streamed(runtime, once.or(numbers)));
        Assertions.assertEquals(List.of(1, 2, 3), streamed(runtime, skipped.or(numbers)));
        Assertions.assertEquals(List.of(1, 3), streamed(runtime, others.or(skipped)));
        /* Nothing is left of what was skipped once for all */
        Assertions.assertEquals(List.of(9, 9, 9), streamed(runtime, numbers.join(skipped, Integer::sum).orElse(this.fallback(9))));
    }

    /* An item that goes on starts streams, and accumulates them, as if nothing had been skipped */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamsStartedByWhatGoesOn(Runtimes runtime) throws Exception
    {
        var sizes = Flow.from(() -> List.of(1, 2, 3)).stream(IterableGenerator::new).setMaxParallelism(2).interruptIf(i -> i == 2);
        var inner = sizes.orElse(() -> 4).stream(size -> new IterableGenerator<>(Collections.nCopies(size, size)));
        var sums = inner.interruptIf(i -> i == 3).or(sizes.pipe(i -> i * 100)).accumulate(GoingOnContractTest::sum);

        Assertions.assertEquals(List.of(1, 16, 900), streamed(runtime, sums));

        var read = Flow.from(() -> List.of(1)).interrupt().orElse(() -> List.of(7, 8)).stream(IterableGenerator::new);
        Assertions.assertEquals(List.of(7, 8), streamed(runtime, read));
        /* A stream that never starts has no items to replace */
        var unread = Flow.from(() -> List.of(1)).interrupt().stream(IterableGenerator::new).orElse(this.fallback(9));
        Assertions.assertEquals(List.of(), streamed(runtime, unread));
        Assertions.assertEquals(0, this.fallbacks.get());
    }

    /* It goes on, but relates to nothing */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAnItemWithoutATime(Runtimes runtime) throws Exception
    {
        var log = new CopyOnWriteArrayList<String>();
        var others = seconds(1, 2, 3);
        var timed = Flow.from(() -> List.of(1, 2, 3)).stream(IterableGenerator::new)
            .interruptIf(i -> i == 2)
            .timed(Instant::ofEpochSecond, IN_ORDER)
            .orElse(this.fallback(9));
        timed.sink(i -> log.add("" + i));
        timed.join(Window.within(Duration.ZERO, others).on(i -> i, i -> i), Integer::sum).sink(i -> log.add("pair " + i));
        timed.join(Window.within(TEN_SECONDS, others).latest().on(_ -> "", _ -> ""), (i, latest) -> i + " reads " + latest.isPresent()).sink(log::add);
        timed.waitFor(Window.within(TEN_SECONDS, others)).sink(i -> log.add("after " + i));

        runtime.run(timed);

        Assertions.assertEquals(
            Set.of("1", "9", "3", "pair 2", "pair 6", "1 reads true", "9 reads false", "3 reads true", "after 1", "after 9", "after 3"),
            Set.copyOf(log)
        );
        Assertions.assertEquals(11, log.size());
    }

    /* What was skipped is outside of the stream, so these may go on before their item has a time. Windows need it all the same */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWindowsGetWhatGoesOn(Runtimes runtime) throws Exception
    {
        var seconds = Flow.stream(() -> new IterableGenerator<>(IntStream.range(0, 300).boxed().toList()))
            .interruptIf(i -> i == 7)
            .timed(Instant::ofEpochSecond, IN_ORDER);
        var numbers = seconds.join(skipped(), Integer::sum);
        var nested = numbers.stream(i -> new IterableGenerator<>(List.of(i)));
        List<FlowOut<Integer>> goingOn = List.of(
            numbers.orElse(() -> 1),
            numbers.or(Flow.from(() -> 1)),
            nested.accumulate(Collection::size),
            nested.accumulate(() -> 0, Integer::sum),
            seconds.waitFor(nested)
        );
        var all = goingOn.stream().map(values -> values.accumulate(Collection::size).collect()).toList();
        var timed = goingOn.stream()
            .map(values -> values.accumulate(Window.tumbling(TEN_SECONDS), (_, window) -> window.size()).accumulate(GoingOnContractTest::sum).collect())
            .toList();

        var output = runtime.run(all.getFirst());

        /* One has no time, nor a value to pass once its stream is over */
        Assertions.assertEquals(List.of(300, 300, 300, 300, 299), all.stream().map(output::get).toList());
        Assertions.assertEquals(List.of(299, 299, 299, 299, 299), timed.stream().map(output::get).toList());
    }

    /* What an item waits for may come in another run: it isn't skipped, but left to that run */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWhatIsLeftToTheNextRunHasNoFallback(Runtimes runtime) throws Exception
    {
        var log = new CopyOnWriteArrayList<String>();
        var done = new CopyOnWriteArrayList<Integer>();
        int[] index = { 0 };
        var shipments = Flow.<Integer>stream(() -> () -> {
            if (index[0] == 2)
                return Next.end();
            int shipment = 10 * index[0]++;
            return Next.item(shipment).onDone(() -> done.add(shipment));
        }).timed(Instant::ofEpochSecond, IN_ORDER);
        var waited = shipments.waitFor(Window.within(TEN_SECONDS, labels()));
        waited.orElse(this.fallback(9)).sink(i -> log.add("orElse " + i));
        waited.or(shipments).sink(i -> log.add("or " + i));

        runtime.run(shipments);

        Assertions.assertEquals(Set.of("orElse 0", "or 0"), Set.copyOf(log));
        Assertions.assertEquals(List.of(0), done);
        Assertions.assertEquals(0, this.fallbacks.get());
    }

    /* Nor is it accumulated without its last parcel, which waits with it, although the others were there */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWhatIsLeftToTheNextRunIsntAccumulated(Runtimes runtime) throws Exception
    {
        var log = new CopyOnWriteArrayList<String>();
        var shipments = Flow.stream(() -> new IterableGenerator<>(List.of(0, 10))).timed(Instant::ofEpochSecond, IN_ORDER);
        var waited = shipments.waitFor(Window.within(TEN_SECONDS, labels()));
        var parcels = shipments.stream(_ -> new IterableGenerator<>(List.of(1, 2, 3)));
        var ready = parcels.interruptIf(i -> i == 3).or(parcels.interruptIf(i -> i < 3).join(waited, (i, _) -> i));
        ready.accumulate(List::copyOf).join(shipments, (all, i) -> i + ": " + all).sink(log::add);
        ready.accumulate(() -> 0, Integer::sum).join(shipments, (sum, i) -> i + ": " + sum).sink(log::add);

        runtime.run(shipments);

        Assertions.assertEquals(Set.of("0: [1, 2, 3]", "0: 6"), Set.copyOf(log));
    }

    /* At 0 and 15 seconds, and later ones in another run. It takes a while to stop, so what doesn't wait for them has gone on by then */
    private static FlowOut<Integer> labels()
    {
        int[] next = { 0 };
        return Flow.<Integer>stream(() -> () -> {
            if (next[0] < 2)
                return Next.item(15 * next[0]++);
            Thread.sleep(50);
            return Next.stop();
        }).timed(Instant::ofEpochSecond, IN_ORDER);
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWhatIsOpenedIsClosedOnceWhatGoesOnIsDone(Runtimes runtime) throws Exception
    {
        var log = new CopyOnWriteArrayList<String>();
        AutoCloseable backup = () -> log.add("closed backup");
        var opened = Flow.from(() -> List.of(1, 2)).stream(IterableGenerator::new)
            .interruptIf(i -> i == 2)
            .<AutoCloseable>open(i -> () -> log.add("closed " + i));
        opened.orElse(() -> backup).sink(i -> log.add(i == backup ? "read backup" : "read"));

        if (runtime.name().startsWith("CODED"))
            return;
        runtime.run(opened);

        /* What the fallback gives isn't opened by it: it's a value as any other */
        Assertions.assertEquals(Set.of("read", "closed 1", "read backup"), Set.copyOf(log));
        Assertions.assertTrue(log.indexOf("read") < log.indexOf("closed 1"));

        var kept = opened.orElse(() -> backup).accumulate(Collection::size);
        Assertions.assertThrows(CompilationException.class, () -> runtime.compile(kept));
    }

    /* As for a join */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testTwoStreamsDontGoOnTogether(Runtimes runtime)
    {
        var error = Assertions.assertThrows(CompilationException.class, () -> runtime.compile(seconds(1).or(seconds(2))));

        Assertions.assertTrue(error.getMessage().contains("different streams"), error.getMessage());
    }

    private Extractor<Integer> fallback(int value)
    {
        return () -> {
            this.fallbacks.incrementAndGet();
            return value;
        };
    }

    private static FlowOut<Integer> skipped()
    {
        return Flow.from(() -> 1).interrupt();
    }

    private static FlowOut<Integer> seconds(Integer... seconds)
    {
        return Flow.from(() -> Arrays.asList(seconds)).stream(IterableGenerator::new).timed(Instant::ofEpochSecond, IN_ORDER);
    }

    private static int sum(Collection<Integer> values)
    {
        return values.stream().mapToInt(Integer::intValue).sum();
    }

    private static <T> Optional<T> result(Runtimes runtime, FlowOut<T> node) throws Exception
    {
        var recipient = node.collect();
        var output = runtime.run(recipient);
        return output.has(recipient) ? Optional.of(output.get(recipient)) : Optional.empty();
    }

    /**
     * @return what comes out of a stream, in generation order
     */
    private static List<Integer> streamed(Runtimes runtime, FlowOut<Integer> node) throws Exception
    {
        var recipient = node.<List<Integer>>accumulate(ArrayList::new).collect();
        return runtime.run(recipient).get(recipient);
    }
}
