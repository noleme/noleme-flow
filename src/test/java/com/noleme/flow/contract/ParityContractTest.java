package com.noleme.flow.contract;

import com.noleme.flow.CurrentIn;
import com.noleme.flow.CurrentOut;
import com.noleme.flow.Flow;
import com.noleme.flow.actor.accumulator.AccumulationException;
import com.noleme.flow.actor.generator.IntegerGenerator;
import com.noleme.flow.actor.generator.LongGenerator;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.slice.SinkSlice;
import com.noleme.flow.slice.TestPipe;
import com.noleme.flow.slice.TestSource;
import com.noleme.flow.slice.TestStreamSource;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

/**
 * Scenarios that used to be tested on one runtime only.
 */
class ParityContractTest
{
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamGeneratorWithJoin2(Runtimes runtime) throws Exception
    {
        var flowA = Flow
            .stream(() -> new IntegerGenerator(1, 500_000_000, i -> i * 3)).setMaxParallelism(2)
            .pipe(i -> i + 1)
            .accumulate(Collection::size)
        ;

        var flowB = Flow
            .stream(() -> new IntegerGenerator(1, 500_000_000, i -> i * 2)).setMaxParallelism(2)
            .pipe(i -> i + 2)
            .join(flowA, (b, a) -> a * b)
            .accumulate(ls -> ls.stream()
                .reduce(Integer::sum)
                .orElseThrow(() -> new AccumulationException("Could not sum stream data."))
            )
            .collect()
        ;

        Assertions.assertEquals(1610613819, runtime.run(flowB).get(flowB));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamGeneratorWithJoin3(Runtimes runtime) throws Exception
    {
        var flowA = Flow
            .stream(() -> new LongGenerator(1, 500_000_000L, i -> i * 3)).setMaxParallelism(2)
            .pipe(i -> i + 1)
            .accumulate(Collection::size)
        ;

        var flowB = Flow
            .stream(() -> new LongGenerator(1, 500_000_000, i -> i * 2)).setMaxParallelism(3)
            .pipe(i -> i + 2)
            .join(flowA, (b, a) -> a * b)
            .accumulate(ls -> ls.stream()
                .reduce(Long::sum)
                .orElseThrow(() -> new AccumulationException("Could not sum stream data."))
            )
        ;

        var flow = flowA.join(flowB, Long::sum).collect();

        Assertions.assertEquals(10_200_548_430L, runtime.run(flow).get(flow));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testFlowAfterStream(Runtimes runtime) throws Exception
    {
        var streamed = new AtomicBoolean();
        var ranAfterStream = new AtomicBoolean();

        var flowA = Flow
            .from(() -> List.of(1, 2, 3))
            .stream(IterableGenerator::new)
            .pipe(i -> i + 1)
            .pipe(i -> {
                streamed.set(true);
                return i;
            })
        ;
        var accumulated = flowA
            .pipe(i -> i * 3)
            .accumulate(ls -> ls.stream().reduce(Integer::sum).orElseThrow())
        ;
        var flow = accumulated.collect();
        /* To wait for a stream, a node waits for its accumulator */
        var flowB = Flow.from(() -> 2).waitFor(accumulated).sink(i -> { ranAfterStream.set(streamed.get()); });

        var output = runtime.run(flow, flowB);

        Assertions.assertEquals(27, output.get(flow));
        Assertions.assertTrue(ranAfterStream.get(), "the node waiting for the stream ran before it");
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testSlices(Runtimes runtime) throws Exception
    {
        var fromSource = Flow.from(new TestSource()).pipe(input -> input + "_append").asFlow().collect();
        var throughPipe = Flow.from(() -> "some_input").pipe(new TestPipe()).asFlow().collect();
        var intoSink = new Captured();
        Flow.from(() -> "some_input").pipe(input -> input + "_append").sink(intoSink);
        var allThree = new Captured();
        Flow.from(new TestSource()).pipe(new TestPipe()).sink(allThree);

        var output = runtime.run(fromSource, throughPipe, intoSink.node, allThree.node);

        Assertions.assertEquals("abc_def_append", output.get(fromSource));
        Assertions.assertEquals("some_input_ghi_klm", output.get(throughPipe));
        Assertions.assertEquals(List.of("some_input_append_nop"), intoSink.sorted());
        Assertions.assertEquals(List.of("abc_def_ghi_klm_nop"), allThree.sorted());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamSlices(Runtimes runtime) throws Exception
    {
        var fromSlice = new Captured();
        Flow.from(new TestStreamSource()).pipe(new TestPipe()).sink(fromSlice);
        var fromGenerator = new Captured();
        Flow.from(() -> List.of("abc", "def")).stream(IterableGenerator::new).pipe(new TestPipe()).sink(fromGenerator);

        runtime.run(fromSlice.node, fromGenerator.node);

        Assertions.assertEquals(
            List.of("abc:_ghi_klm_nop", "def:_ghi_klm_nop", "ghi:_ghi_klm_nop", "klm:_ghi_klm_nop", "nop:_ghi_klm_nop"),
            fromSlice.sorted()
        );
        Assertions.assertEquals(List.of("abc_ghi_klm_nop", "def_ghi_klm_nop"), fromGenerator.sorted());
    }

    /**
     * A sink slice like TestSink, which keeps what it receives.
     */
    private static class Captured extends SinkSlice<String>
    {
        private final Queue<String> values = new ConcurrentLinkedQueue<>();
        private CurrentIn<?> node;

        @Override
        public CurrentIn<?> out(CurrentOut<String> upstream)
        {
            this.node = upstream.pipe(v -> v + "_nop").sink(this.values::add);
            return this.node;
        }

        List<String> sorted()
        {
            return this.values.stream().sorted().collect(Collectors.toList());
        }
    }
}
