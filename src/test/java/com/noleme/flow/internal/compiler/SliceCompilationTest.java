package com.noleme.flow.internal.compiler;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Sink;
import com.noleme.flow.actor.accumulator.Accumulator;
import com.noleme.flow.actor.extractor.Extractor;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.model.Unit;
import com.noleme.flow.node.Node;
import com.noleme.flow.slice.Slice;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Slices exist in the definition only: a flow built with slices compiles to the same model as the same flow written out.
 */
class SliceCompilationTest
{
    private static final Extractor<List<String>> LINES = () -> List.of("a b", "c");
    private static final Extractor<Integer> FACTOR = () -> 2;
    private static final Function<List<String>, Generator<String>> EACH = IterableGenerator::new;
    private static final Transformer<String, String> STRIP = String::strip;
    private static final Transformer<String, Integer> WORDS = line -> line.split(" ").length;
    private static final BiTransformer<Integer, Integer, Integer> SCALE = (words, factor) -> words * factor;
    private static final Accumulator<Integer, Integer> SUM = values -> values.stream().mapToInt(Integer::intValue).sum();
    private static final Loader<Integer> LOG = _ -> {};

    @Test
    void testAFlowWithSlicesCompilesLikeTheSameFlowWrittenOut()
    {
        var withSlices = compile(withSlices());

        Assertions.assertEquals(compile(writtenOut()), withSlices);
        /* The comparison isn't vacuous: every step is in it */
        Assertions.assertEquals(11, withSlices.size() - 1, withSlices.toString());
    }

    private static Node[] withSlices()
    {
        Slice<Void, FlowOut<List<String>>> source = Slice.of(() -> Flow.from(LINES));
        Slice<FlowOut<String>, FlowOut<Integer>> words = Slice.of(line -> line
            .pipe(STRIP)
            .pipe(WORDS)
        );
        /* A stream opened and closed inside, a slice within the slice, two inputs and two outputs */
        Slice<Scaling, Totals> totals = Slice.of(in -> {
            var counts = in.lines().stream(EACH::apply).setMaxParallelism(3).pipe(words);
            return new Totals(
                counts.accumulate(SUM),
                counts.join(in.factor(), SCALE).accumulate(SUM)
            );
        });
        Slice<FlowOut<Integer>, Sink<Integer>> log = Slice.of(value -> value.sink(LOG));

        var out = totals.apply(new Scaling(Flow.from(source), Flow.from(FACTOR)));
        var logged = out.plain().sink(log);
        return new Node[]{logged, out.scaled().waitFor(logged).collect("scaled")};
    }

    private static Node[] writtenOut()
    {
        var lines = Flow.from(LINES);
        var factor = Flow.from(FACTOR);
        var counts = lines.stream(EACH::apply).setMaxParallelism(3)
            .pipe(STRIP)
            .pipe(WORDS)
        ;
        var plain = counts.accumulate(SUM);
        var scaled = counts.join(factor, SCALE).accumulate(SUM);
        var logged = plain.sink(LOG);
        return new Node[]{logged, scaled.waitFor(logged).collect("scaled")};
    }

    private record Scaling(FlowOut<List<String>> lines, FlowOut<Integer> factor) {}

    private record Totals(FlowOut<Integer> plain, FlowOut<Integer> scaled) {}

    /**
     * Everything a compiled flow holds, with each id replaced by its position in the order: two graphs of the same shape
     * and actors give the same lines.
     */
    private static List<String> compile(Node... nodes)
    {
        var flow = Compiler.compile(List.of(nodes));
        var order = flow.order().stream().flatMap(SliceCompilationTest::steps).toList();
        Assertions.assertEquals(flow.steps().keySet(), Set.copyOf(order));
        /* Two steps of a kind on one line would be taken for each other */
        Assertions.assertEquals(order.size(), order.stream().map(NodeId::label).distinct().count(), order::toString);

        return Stream.concat(Stream.of(flow.order().toString()), order.stream().map(id -> describe(flow, id)))
            .map(line -> IntStream.range(0, order.size())
                .boxed()
                .reduce(line, (l, i) -> l.replace(order.get(i).label(), "" + i), (a, _) -> a)
            )
            .toList()
        ;
    }

    private static String describe(CompiledFlow flow, NodeId id)
    {
        var step = switch (flow.steps().get(id)) {
            /* The supplier is a new object in each compilation */
            case Step.Generate(_, _, var input, var maxParallelism, _) -> "Generate[" + input + ", " + maxParallelism + "]";
            case Step other -> other.toString();
        };
        return String.join(" | ",
            step,
            flow.requirements().get(id).toString(),
            flow.dependents().get(id).toString(),
            flow.generatorOf(id).toString(),
            flow.enclosingOf(id).toString(),
            "" + flow.consumersOf(id)
        );
    }

    private static Stream<NodeId> steps(Unit unit)
    {
        return switch (unit) {
            case Unit.Single(var step) -> Stream.of(step);
            case Unit.Segment(var generator, var units) -> Stream.concat(Stream.of(generator), units.stream().flatMap(SliceCompilationTest::steps));
            case Unit.Group(var segments) -> segments.stream().flatMap(SliceCompilationTest::steps);
        };
    }
}
