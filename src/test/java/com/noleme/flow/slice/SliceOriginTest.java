package com.noleme.flow.slice;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.node.Node;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

class SliceOriginTest
{
    @Test
    void testNodesRecordTheApplicationThatCreatedThem()
    {
        Slice<FlowOut<String>, FlowOut<Integer>> parse = Slice.of("parse", line -> line.pipe(Integer::parseInt));
        Slice<FlowOut<String>, Parsed> report = Slice.of("report", line -> new Parsed(line.pipe(String::strip), line.pipe(parse)));
        var line = Flow.from(() -> "1");

        var parsed = line.pipe(report);
        var again = line.pipe(report);
        var after = parsed.number().pipe(i -> i + 1);

        var inReport = parsed.stripped().getOrigin().orElseThrow();
        var inParse = parsed.number().getOrigin().orElseThrow();
        Assertions.assertEquals(Optional.of("report"), inReport.slice());
        Assertions.assertEquals(Optional.empty(), inReport.enclosing());
        Assertions.assertEquals(Optional.of("parse"), inParse.slice());
        Assertions.assertEquals(Optional.of(inReport), inParse.enclosing());
        Assertions.assertNotEquals(inReport, again.stripped().getOrigin().orElseThrow());
        /* What a slice is applied to, and what is bound to its outputs, isn't its own */
        Assertions.assertEquals(Optional.empty(), line.getOrigin());
        Assertions.assertEquals(Optional.empty(), after.getOrigin());
    }

    @Test
    void testAFailedDefinitionLeavesNoOriginBehind()
    {
        Slice<Void, FlowOut<String>> failing = Slice.of(() -> { throw new IllegalStateException("no definition"); });

        Assertions.assertThrows(IllegalStateException.class, () -> Flow.from(failing));

        Assertions.assertEquals(Optional.empty(), Flow.from(() -> 1).getOrigin());
    }

    /* A slice that collects, which fails in a stream: the message says which use of which slice, the same in each build */
    @Test
    void testCompilationErrorsTellWhichSliceCreatedANode()
    {
        for (int build = 0; build < 2; build++)
        {
            var message = Assertions.assertThrows(CompilationException.class, () -> Flow.createPipeline(probedTwice())).getMessage();

            Assertions.assertTrue(message.contains("(in report#1/probe#2) collects"), message);
            Assertions.assertTrue(message.contains("as \"in-stream\""), message);
        }
    }

    /* Nodes that no slice created only tell their name and their line, and an unnamed slice still has a number */
    @Test
    void testCompilationErrorsWithoutANamedSlice()
    {
        Slice<FlowOut<Integer>, FlowOut<Integer>> unnamed = Slice.of(value -> value.accumulate(Collection::size));
        var source = Flow.from(() -> 1).name("source");

        var message = Assertions.assertThrows(CompilationException.class, () -> Flow.createPipeline(source.pipe(unnamed))).getMessage();

        Assertions.assertTrue(message.contains("(in slice#1) accumulates source(" + source.getLocation().orElseThrow() + "), which doesn't run in a stream"), message);
    }

    private static Node probedTwice()
    {
        Slice<Probed, FlowOut<Integer>> probe = Slice.of("probe", in -> in.value().sample(in.as()));
        Slice<FlowOut<List<Integer>>, FlowOut<Integer>> report = Slice.of("report", list -> {
            var size = probe.apply(new Probed(list.pipe(List::size), "at-the-root"));
            var item = probe.apply(new Probed(list.stream(IterableGenerator::new), "in-stream"));
            return item.accumulate(Collection::size).join(size, Integer::sum);
        });
        return Flow.from(() -> List.of(1, 2)).pipe(report).sink(_ -> {});
    }

    private record Parsed(FlowOut<String> stripped, FlowOut<Integer> number) {}

    private record Probed(FlowOut<Integer> value, String as) {}
}
