package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static com.noleme.flow.interruption.InterruptionException.interrupt;

/**
 * Stream behaviours every runtime shares, at stream parallelism 1 and 4. Accumulation order isn't specified, so results are sorted.
 */
class StreamContractTest
{
    static Stream<Arguments> runtimes()
    {
        return Stream.of(Runtimes.values()).flatMap(runtime -> Stream.of(Arguments.of(runtime, 1), Arguments.of(runtime, 4)));
    }

    /* The ReaderGenerator contract: the call that finds the end of input sets hasNext to false and interrupts */
    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testGeneratorInterruptingAtTheEnd(Runtimes runtime, int parallelism) throws Exception
    {
        var result = Flow.from(() -> List.of(1, 2, 3, 4, 5))
            .stream(list -> new EndInterruptingGenerator<>(list)).setMaxParallelism(parallelism)
            .pipe(i -> i * 10)
            .accumulate(StreamContractTest::sorted)
            .collect()
        ;

        Assertions.assertEquals(List.of(10, 20, 30, 40, 50), runtime.run(result).get(result));
    }

    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testGeneratorSkippingOneItemContinues(Runtimes runtime, int parallelism) throws Exception
    {
        var result = Flow.from(() -> List.of(1, 2, 3, 4, 5))
            .stream(list -> new SkippingGenerator(list, 3)).setMaxParallelism(parallelism)
            .pipe(i -> i * 10)
            .accumulate(StreamContractTest::sorted)
            .collect()
        ;

        Assertions.assertEquals(List.of(10, 20, 40, 50), runtime.run(result).get(result));
    }

    /* As good as no limit */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAHugeMaxParallelism(Runtimes runtime) throws Exception
    {
        for (int parallelism : new int[] { 1 << 27, Integer.MAX_VALUE })
        {
            var numbers = Flow.stream(() -> new IterableGenerator<>(List.of(1, 2, 3))).setMaxParallelism(parallelism);
            var all = numbers.accumulate(StreamContractTest::sorted).collect();
            var sum = numbers.accumulate(() -> 0, Integer::sum).collect();

            var output = runtime.run(all, sum);

            Assertions.assertEquals(List.of(1, 2, 3), output.get(all));
            Assertions.assertEquals(6, output.get(sum));
        }
    }

    /* An interruption from next() ends the stream after the items already generated */
    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testGeneratorInterruptingMidStreamEndsIt(Runtimes runtime, int parallelism) throws Exception
    {
        var calls = new AtomicInteger();
        var result = Flow.from(() -> List.of(1, 2, 3, 4, 5))
            .stream(list -> {
                var iterator = list.iterator();
                return () -> {
                    calls.incrementAndGet();
                    int value = iterator.next();
                    if (value == 3)
                        throw interrupt();
                    return Next.item(value);
                };
            }).setMaxParallelism(parallelism)
            .pipe(i -> i * 10)
            .accumulate(StreamContractTest::sorted)
            .collect()
        ;

        Assertions.assertEquals(List.of(10, 20), runtime.run(result).get(result));
        Assertions.assertEquals(3, calls.get());
    }

    /* A generator that returns null breaks its contract: the run fails, naming the generator */
    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testGeneratorReturningNullFailsTheRun(Runtimes runtime, int parallelism)
    {
        var result = Flow.from(() -> 1)
            .<Integer>stream(_ -> () -> null).setMaxParallelism(parallelism).name("nulls")
            .accumulate(StreamContractTest::sorted)
            .collect()
        ;

        var thrown = Assertions.assertThrows(RunException.class, () -> runtime.run(result));
        Assertions.assertTrue(thrown.getMessage().contains("nulls"), thrown.getMessage());
    }

    /* A generator is a single method: a lambda will do */
    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testLambdaGenerator(Runtimes runtime, int parallelism) throws Exception
    {
        var result = Flow.stream(() -> {
                var letters = List.of("a", "b", "c").iterator();
                return () -> letters.hasNext() ? Next.item(letters.next()) : Next.end();
            }).setMaxParallelism(parallelism)
            .accumulate(List::copyOf)
            .collect()
        ;

        Assertions.assertEquals(List.of("a", "b", "c"), runtime.run(result).get(result));
    }

    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testGeneratorInterruptingAtTheFirstCall(Runtimes runtime, int parallelism) throws Exception
    {
        var result = Flow.from(List::<Integer>of)
            .stream(list -> new EndInterruptingGenerator<>(list)).setMaxParallelism(parallelism)
            .pipe(i -> i * 10)
            .accumulate(StreamContractTest::sorted)
            .collect()
        ;

        Assertions.assertEquals(List.of(), runtime.run(result).get(result));
    }

    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testEmptyStreamAccumulatesNothing(Runtimes runtime, int parallelism) throws Exception
    {
        var result = Flow.from(List::<Integer>of)
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .pipe(i -> i * 10)
            .accumulate(StreamContractTest::sorted)
            .collect()
        ;

        Assertions.assertEquals(List.of(), runtime.run(result).get(result));
    }

    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testEmptyStreamAccumulationFeedsAJoin(Runtimes runtime, int parallelism) throws Exception
    {
        var result = Flow.from(List::<Integer>of)
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .pipe(i -> i * 10)
            .accumulate(Collection::size)
            .join(Flow.from(() -> "items: "), (count, label) -> label + count)
            .collect()
        ;

        Assertions.assertEquals("items: 0", runtime.run(result).get(result));
    }

    /* Accumulators are never blocked: they accumulate whatever completed, here nothing */
    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testStreamAfterAnInterruptedUpstream(Runtimes runtime, int parallelism) throws Exception
    {
        var result = Flow.from(() -> List.of(1, 2, 3))
            .interruptIf(list -> true)
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .pipe(i -> i * 10)
            .accumulate(StreamContractTest::sorted)
            .collect()
        ;

        Assertions.assertEquals(List.of(), runtime.run(result).get(result));
    }

    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testEveryItemInterrupted(Runtimes runtime, int parallelism) throws Exception
    {
        var result = Flow.from(() -> List.of(1, 2, 3))
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .pipe(i -> i * 10)
            .interrupt()
            .accumulate(StreamContractTest::sorted)
            .collect()
        ;

        Assertions.assertEquals(List.of(), runtime.run(result).get(result));
    }

    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testFanOut(Runtimes runtime, int parallelism) throws Exception
    {
        var items = Flow.from(() -> List.of(1, 2, 3, 4))
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .pipe(i -> i * 10)
        ;
        var plusOne = items.pipe(i -> i + 1).accumulate(StreamContractTest::sorted);
        var minusOne = items.pipe(i -> i - 1).accumulate(StreamContractTest::sorted);
        var result = plusOne.join(minusOne, List::of).collect();

        Assertions.assertEquals(List.of(List.of(11, 21, 31, 41), List.of(9, 19, 29, 39)), runtime.run(result).get(result));
    }

    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testFanOutWithOneBranchInterruptingEverything(Runtimes runtime, int parallelism) throws Exception
    {
        var items = Flow.from(() -> List.of(1, 2, 3, 4))
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .pipe(i -> i * 10)
        ;
        var kept = items.pipe(i -> i + 1).accumulate(StreamContractTest::sorted);
        var dropped = items.pipe(i -> i - 1).interrupt().accumulate(StreamContractTest::sorted);
        var result = kept.join(dropped, List::of).collect();

        Assertions.assertEquals(List.of(List.of(11, 21, 31, 41), List.of()), runtime.run(result).get(result));
    }

    /* Each item goes on in exactly one of the two branches, the shape the orders app uses to set rejects aside */
    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testStreamSplitByInterruption(Runtimes runtime, int parallelism) throws Exception
    {
        var items = Flow.from(() -> List.of(1, 2, 3, 4, 5, 6, 7, 8, 9, 10))
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .pipe(i -> i)
        ;
        var even = items.interruptIf(i -> i % 2 == 1).pipe(i -> i * 10).accumulate(StreamContractTest::sorted);
        var odd = items.interruptIf(i -> i % 2 == 0).pipe(i -> i * 100).accumulate(StreamContractTest::sorted);
        var result = even.join(odd, List::of).collect();

        Assertions.assertEquals(
            List.of(List.of(20, 40, 60, 80, 100), List.of(100, 300, 500, 700, 900)),
            runtime.run(result).get(result)
        );
    }

    /* Node uids are random, so the compiled order changes with each build: one build can pass by chance */
    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testStreamSplitWithOneBranchJoiningASingleValue(Runtimes runtime, int parallelism) throws Exception
    {
        for (int build = 0; build < 40; build++)
        {
            var items = Flow.from(() -> List.of("a", "bb", "c", "dd", "e"))
                .stream(IterableGenerator::new).setMaxParallelism(parallelism)
                .pipe(String::strip)
            ;
            var rejects = items.interruptIf(s -> s.length() == 1).accumulate(StreamContractTest::sorted);
            var valid = items.interruptIf(s -> s.length() > 1).join(Flow.from(() -> "!"), String::concat).accumulate(StreamContractTest::sorted);
            var result = rejects.join(valid, List::of).collect();

            Assertions.assertEquals(List.of(List.of("bb", "dd"), List.of("a!", "c!", "e!")), runtime.run(result).get(result), "build " + build);
        }
    }

    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testStreamJoinWithAnInterruptedItem(Runtimes runtime, int parallelism) throws Exception
    {
        var result = Flow.from(() -> List.of(1, 2, 3, 4))
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .interruptIf(i -> i == 2)
            .join(Flow.from(() -> 1000), Integer::sum)
            .accumulate(StreamContractTest::sorted)
            .collect()
        ;

        Assertions.assertEquals(List.of(1001, 1003, 1004), runtime.run(result).get(result));
    }

    @ParameterizedTest(name = "{0}, parallelism {1}")
    @MethodSource("runtimes")
    void testTwoAccumulatorsOnTheSameStreamStep(Runtimes runtime, int parallelism) throws Exception
    {
        var items = Flow.from(() -> List.of(1, 2, 3))
            .stream(IterableGenerator::new).setMaxParallelism(parallelism)
            .pipe(i -> i * 10)
        ;
        var first = items.accumulate(StreamContractTest::sorted);
        var second = items.accumulate(StreamContractTest::sorted);
        var result = first.join(second, List::of).collect();

        Assertions.assertEquals(List.of(List.of(10, 20, 30), List.of(10, 20, 30)), runtime.run(result).get(result));
    }

    private static <T extends Comparable<T>> List<T> sorted(Collection<T> items)
    {
        var list = new ArrayList<>(items);
        list.sort(null);
        return list;
    }

    /**
     * Ends its stream the way connectors' ReaderGenerator does.
     */
    private static class EndInterruptingGenerator<T> implements Generator<T>
    {
        private final Iterator<T> iterator;

        EndInterruptingGenerator(List<T> items)
        {
            this.iterator = items.iterator();
        }

        @Override
        public Next<T> next()
        {
            if (this.iterator.hasNext())
                return Next.item(this.iterator.next());
            throw interrupt();
        }
    }

    /**
     * Skips one value, and goes on with the next ones.
     */
    private static class SkippingGenerator implements Generator<Integer>
    {
        private final List<Integer> items;
        private final int skipped;
        private int index;

        SkippingGenerator(List<Integer> items, int skipped)
        {
            this.items = items;
            this.skipped = skipped;
        }

        @Override
        public Next<Integer> next()
        {
            if (this.index >= this.items.size())
                return Next.end();
            int value = this.items.get(this.index++);
            return value == this.skipped ? Next.skip() : Next.item(value);
        }
    }
}
