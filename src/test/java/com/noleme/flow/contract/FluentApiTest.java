package com.noleme.flow.contract;

import com.noleme.flow.Concurrency;
import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.ParallelOptions;
import com.noleme.flow.PipelineOptions;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.slice.Slice;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.node.Node;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * The fluent helpers of the DAG definition API.
 */
class FluentApiTest
{
    /* After a slice, the node is only known as a FlowOut: naming, drifting and sampling still work on it */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testDecoratorsAfterASlice(Runtimes runtime) throws Exception
    {
        var drifted = new ConcurrentLinkedQueue<Integer>();
        Slice<FlowOut<Integer>, FlowOut<Integer>> slice = Slice.of(upstream -> upstream.pipe(i -> i + 1));
        FlowOut<Integer> sliced = Flow.from(() -> 1).pipe(slice);

        Assertions.assertSame(sliced, sliced.name("sliced"));
        Assertions.assertSame(sliced, sliced.driftSink(drifted::add));
        Assertions.assertSame(sliced, sliced.sample("sliced-sample"));
        var output = runtime.run(sliced.pipe(i -> i * 10).collect("result"));

        Assertions.assertEquals("sliced", sliced.getName());
        Assertions.assertEquals(List.of(2), List.copyOf(drifted));
        Assertions.assertEquals(2, output.get("sliced-sample", Integer.class));
        Assertions.assertEquals(20, output.get("result", Integer.class));
    }

    /* A stream's items are sampled like they are collected: the compilation rejects it, naming the node */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testSamplingStreamItemsIsRejected(Runtimes runtime)
    {
        FlowOut<Integer> items = Flow.from(() -> List.of(1, 2)).stream(IterableGenerator::new);
        var sampled = items.name("items").sample("items-sample").accumulate();

        var thrown = Assertions.assertThrows(CompilationException.class, () -> runtime.compile(sampled));

        Assertions.assertTrue(thrown.getMessage().contains("items(FluentApiTest.java:"), thrown.getMessage());
        Assertions.assertTrue(thrown.getMessage().contains("\"items-sample\""), thrown.getMessage());
    }

    @Test
    void testDecoratorsReturnTheSameNode()
    {
        var source = Flow.from(() -> 1);
        Assertions.assertSame(source, source.driftSink(v -> {}));
        Assertions.assertSame(source, source.sample("source-sample"));
        Assertions.assertSame(source, source.name("source"));
        Assertions.assertEquals("source", source.getName());

        var pipe = source.pipe(i -> i + 1);
        Assertions.assertSame(pipe, pipe.driftSink(v -> {}));
        Assertions.assertSame(pipe, pipe.sample("pipe-sample"));
        Assertions.assertSame(pipe, pipe.name("pipe"));
        Assertions.assertEquals("pipe", pipe.getName());

        var join = source.join(pipe, Integer::sum);
        Assertions.assertSame(join, join.driftSink(v -> {}));
        Assertions.assertSame(join, join.sample("join-sample"));
        Assertions.assertSame(join, join.name("join"));

        var sink = join.sink(v -> {});
        Assertions.assertSame(sink, sink.name("sink"));

        var generator = Flow.from(() -> List.of(1, 2)).stream(IterableGenerator::new);
        Assertions.assertSame(generator, generator.driftSink(v -> {}));
        Assertions.assertSame(generator, generator.name("generator"));

        var streamPipe = generator.pipe(i -> i + 1);
        Assertions.assertSame(streamPipe, streamPipe.driftSink(v -> {}));
        Assertions.assertSame(streamPipe, streamPipe.name("stream pipe"));

        var streamJoin = streamPipe.join(source, Integer::sum);
        Assertions.assertSame(streamJoin, streamJoin.driftSink(v -> {}));
        Assertions.assertSame(streamJoin, streamJoin.name("stream join"));

        var streamSink = streamJoin.sink(v -> {});
        Assertions.assertSame(streamSink, streamSink.name("stream sink"));

        var accumulator = streamJoin.accumulate();
        Assertions.assertSame(accumulator, accumulator.driftSink(v -> {}));
        Assertions.assertSame(accumulator, accumulator.sample("accumulator-sample"));
        Assertions.assertSame(accumulator, accumulator.name("accumulator"));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testSamplesAndDriftSinksSeeTheValue(Runtimes runtime) throws Exception
    {
        var drifted = new ConcurrentLinkedQueue<Integer>();
        var result = Flow.from(() -> 1).sample("first").pipe(i -> i + 1).driftSink(drifted::add).collect();

        var output = runtime.run(result);

        Assertions.assertEquals(1, output.get("first"));
        Assertions.assertEquals(2, output.get(result));
        Assertions.assertEquals(List.of(2), new ArrayList<>(drifted));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStaticHelpers(Runtimes runtime) throws Exception
    {
        var fromTransformer = Flow.from(String::length, "abcd").collect();

        var generator = Flow.from(() -> List.of(1, 2, 3)).stream(IterableGenerator::new);
        var joined = generator.pipe(i -> i * 10).join(Flow.from(() -> 1), Integer::sum);
        Queue<Integer> sunk = new ConcurrentLinkedQueue<>();
        joined.sink(sunk::add);
        var streamed = joined.accumulate(FluentApiTest::sorted).collect();

        var aggregated = Flow.from(() -> List.of(1, 2, 3)).pipe(Flow.aggregate((Integer i) -> i * 2)).collect();
        var aggregatedJoin = Flow.from(() -> List.of(1, 2)).join(Flow.from(() -> 10), Flow.aggregate((Integer i, Integer x) -> i + x)).collect();

        var output = runtime.run(fromTransformer, streamed, aggregated, aggregatedJoin);

        Assertions.assertEquals(4, output.get(fromTransformer));
        Assertions.assertEquals(List.of(11, 21, 31), output.get(streamed));
        Assertions.assertEquals(List.of(11, 21, 31), sorted(sunk));
        Assertions.assertEquals(List.of(2, 4, 6), output.get(aggregated));
        Assertions.assertEquals(List.of(11, 12), output.get(aggregatedJoin));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamsFromEveryKindOfNode(Runtimes runtime) throws Exception
    {
        var fromPipe = Flow.from(() -> 2).pipe(n -> List.of(n, n + 1)).stream(IterableGenerator::new).accumulate(FluentApiTest::sorted).collect();
        var fromJoin = Flow.from(() -> 1).join(Flow.from(() -> 2), List::of).stream(IterableGenerator::new).accumulate(FluentApiTest::sorted).collect();

        var accumulated = Flow.from(() -> List.of(1, 2, 3)).stream(IterableGenerator::new).accumulate();
        var size = accumulated.pipe(Collection::size).collect();
        var restreamed = accumulated.stream(IterableGenerator::new).pipe(i -> i + 100).accumulate(FluentApiTest::sorted).collect();

        var output = runtime.run(fromPipe, fromJoin, size, restreamed);

        Assertions.assertEquals(List.of(2, 3), output.get(fromPipe));
        Assertions.assertEquals(List.of(1, 2), output.get(fromJoin));
        Assertions.assertEquals(3, output.get(size));
        Assertions.assertEquals(List.of(101, 102, 103), output.get(restreamed));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWaitForSeveralNodes(Runtimes runtime) throws Exception
    {
        Queue<String> trace = new ConcurrentLinkedQueue<>();
        var a = Flow.from(() -> "a").sink(trace::add);
        var b = Flow.from(() -> "b").sink(trace::add);
        var c = Flow.from(() -> "c").waitFor(a, b).sink(trace::add);

        runtime.run(a, b, c);

        Assertions.assertEquals(3, trace.size());
        Assertions.assertEquals("c", new ArrayList<>(trace).get(2));
    }

    @Test
    void testCreateEntryPoints() throws Exception
    {
        var input = Input.of("value", 4);
        var fromInput = Flow.<Integer>from("value").pipe(i -> i * 2).collect();
        Queue<Integer> sunk = new ConcurrentLinkedQueue<>();
        var sink = Flow.from(() -> 3).sink(sunk::add);

        Assertions.assertEquals(8, Flow.createPipeline(fromInput).run(input).get(fromInput));
        Assertions.assertEquals(8, Flow.createPipeline(new PipelineOptions(), fromInput).run(input).get(fromInput));
        Assertions.assertEquals(8, Flow.createParallel(Concurrency.Strategy.PROCESSORS, fromInput).run(input).get(fromInput));
        Flow.createParallel(ParallelOptions.of(Concurrency.Strategy.HALF_PROCESSORS), sink).run();
        Assertions.assertEquals(List.of(3), new ArrayList<>(sunk));
    }

    @Test
    void testSourcesOfADiamond()
    {
        var source = Flow.from(() -> 1);
        var other = Flow.from(() -> 2);
        var left = source.pipe(i -> i + 1);
        var right = source.pipe(i -> i * 2).join(other, Integer::sum);
        var join = left.join(right, Integer::sum);

        Assertions.assertEquals(Set.<Node>of(source, other), Flow.sources(join));
    }

    private static <T extends Comparable<T>> List<T> sorted(Collection<T> items)
    {
        var list = new ArrayList<>(items);
        list.sort(null);
        return list;
    }
}
