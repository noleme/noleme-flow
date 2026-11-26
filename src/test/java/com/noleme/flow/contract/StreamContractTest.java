package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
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
    void testGeneratorInterruptingOneItemContinues(Runtimes runtime, int parallelism) throws Exception
    {
        var result = Flow.from(() -> List.of(1, 2, 3, 4, 5))
            .stream(list -> new SkippingGenerator(list, 3)).setMaxParallelism(parallelism)
            .pipe(i -> i * 10)
            .accumulate(StreamContractTest::sorted)
            .collect()
        ;

        Assertions.assertEquals(List.of(10, 20, 40, 50), runtime.run(result).get(result));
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
        private volatile boolean hasNext = true;

        EndInterruptingGenerator(List<T> items)
        {
            this.iterator = items.iterator();
        }

        @Override
        public boolean hasNext()
        {
            return this.hasNext;
        }

        @Override
        public T generate()
        {
            if (this.iterator.hasNext())
                return this.iterator.next();
            this.hasNext = false;
            throw interrupt();
        }
    }

    /**
     * Interrupts on one value, and goes on with the next ones.
     */
    private static class SkippingGenerator implements Generator<Integer>
    {
        private final List<Integer> items;
        private final int skipped;
        private volatile int index;

        SkippingGenerator(List<Integer> items, int skipped)
        {
            this.items = items;
            this.skipped = skipped;
        }

        @Override
        public boolean hasNext()
        {
            return this.index < this.items.size();
        }

        @Override
        public Integer generate()
        {
            int value = this.items.get(this.index++);
            if (value == this.skipped)
                throw interrupt();
            return value;
        }
    }
}
