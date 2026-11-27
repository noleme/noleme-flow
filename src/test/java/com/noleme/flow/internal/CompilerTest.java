package com.noleme.flow.internal;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.node.Node;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

class CompilerTest
{
    @Test
    void testLinearChain() throws Exception
    {
        var sink = Flow.from(() -> 1).name("a").pipe(i -> i + 1).name("b").sink(i -> {}).name("c");

        var flow = Compiler.compile(List.of(sink));

        Assertions.assertEquals(List.of("a", "b", "c"), names(flow));
        assertRespectsRequirements(flow);
    }

    @Test
    void testDiamond() throws Exception
    {
        var a = Flow.from(() -> 1).name("a");
        var b = a.pipe(i -> i + 1).name("b");
        var c = a.pipe(i -> i * 2).name("c");
        var d = b.join(c, Integer::sum).name("d");

        var flow = Compiler.compile(List.of(d));

        Assertions.assertEquals("a", names(flow).getFirst());
        Assertions.assertEquals("d", names(flow).getLast());
        Assertions.assertEquals(2, flow.consumersOf(id(flow, "a")));
        assertRespectsRequirements(flow);
    }

    @Test
    void testStackedDiamondsCompileInLinearTime()
    {
        FlowOut<Integer> current = Flow.from(() -> 0);
        for (int i = 0; i < 30; i++)
            current = current.pipe(v -> v + 1).join(current.pipe(v -> v + 1), Math::max);
        Node last = current;

        var flow = Assertions.assertTimeoutPreemptively(Duration.ofSeconds(1), () -> Compiler.compile(List.of(last)));

        Assertions.assertEquals(1 + 30 * 3, flow.steps().size());
        assertRespectsRequirements(flow);
    }

    @Test
    void testStreamJoinedToASingleValueComesAfterIt() throws Exception
    {
        var factor = Flow.from(() -> 10).name("factor").pipe(i -> i * 2).name("scaled");
        var total = Flow.from(() -> List.of(1, 2, 3)).name("items")
            .stream(IterableGenerator::new).name("gen")
            .pipe(i -> i + 1).name("plus")
            .join(factor, (i, f) -> i * f).name("times")
            .accumulate(Collection::size).name("total")
        ;

        var flow = Compiler.compile(List.of(total));

        var order = names(flow);
        Assertions.assertTrue(order.indexOf("scaled") < order.indexOf("[gen,plus,times]"), order.toString());
        Assertions.assertEquals("total", order.getLast());
        assertRespectsRequirements(flow);
    }

    /* The B10 shape: on 0.18.2 the rejects accumulator could be ordered before the stream it accumulates */
    @Test
    void testSplitStreamComesBeforeEveryConsumer() throws Exception
    {
        for (int build = 0; build < 50; build++)
        {
            var items = Flow.from(() -> List.of("a", "bb")).name("items").stream(IterableGenerator::new).name("gen").pipe(String::strip).name("strip");
            var rejects = items.interruptIf(s -> s.length() == 1).name("long").accumulate(List::copyOf).name("rejects");
            var valid = items.interruptIf(s -> s.length() > 1).name("short").join(Flow.from(() -> "!").name("mark"), String::concat).name("marked").accumulate(List::copyOf).name("valid");

            var flow = Compiler.compile(List.of(rejects.join(valid, List::of).name("result")));

            var order = names(flow);
            var segment = order.stream().filter(n -> n.startsWith("[gen")).findFirst().orElseThrow();
            Assertions.assertTrue(order.indexOf(segment) < order.indexOf("rejects"), order.toString());
            Assertions.assertTrue(order.indexOf(segment) < order.indexOf("valid"), order.toString());
            Assertions.assertTrue(order.indexOf("mark") < order.indexOf(segment), order.toString());
            assertRespectsRequirements(flow);
        }
    }

    @Test
    void testFlowAfterStream() throws Exception
    {
        var stream = Flow.from(() -> List.of(1, 2)).name("items").stream(IterableGenerator::new).name("gen").pipe(i -> i).name("pipe");
        var after = Flow.from(() -> 2).name("later").sink(i -> {}).name("later-sink");
        after.after(stream);

        var flow = Compiler.compile(List.of(stream.accumulate().name("acc"), after));

        var order = names(flow);
        Assertions.assertTrue(order.indexOf("[gen,pipe]") < order.indexOf("later-sink"), order.toString());
        assertRespectsRequirements(flow);
    }

    @Test
    void testStreamAfterStream() throws Exception
    {
        var first = Flow.from(() -> List.of(1, 2)).name("items-1").stream(IterableGenerator::new).name("gen-1").pipe(i -> i).name("pipe-1");
        var second = Flow.from(() -> List.of(3, 4)).name("items-2").stream(IterableGenerator::new).name("gen-2");
        second.after(first);
        var acc = second.pipe(i -> i).name("pipe-2").accumulate().name("acc-2");

        var flow = Compiler.compile(List.of(first.accumulate().name("acc-1"), acc));

        var order = names(flow);
        Assertions.assertTrue(order.indexOf("[gen-1,pipe-1]") < order.indexOf("[gen-2,pipe-2]"), order.toString());
        assertRespectsRequirements(flow);
    }

    @Test
    void testCyclesAreRejected()
    {
        assertCycleRejected(() -> {
            var source = Flow.from(() -> 1);
            var tail = source.pipe(i -> i + 1).pipe(i -> i * 2);
            source.after(tail);
            return tail;
        });
        assertCycleRejected(() -> {
            var a = Flow.from(() -> "a");
            var b = Flow.from(() -> "b");
            var c = Flow.from(() -> "c");
            a.after(b);
            b.after(c);
            c.after(a);
            return a;
        });
        assertCycleRejected(() -> {
            var source = Flow.from(() -> List.of(1));
            var stream = source.stream(IterableGenerator::new);
            var pipe = stream.pipe(i -> i);
            stream.after(pipe.pipe(i -> i));
            return pipe;
        });
    }

    /* A node attached only through after() isn't reached through data edges */
    @Test
    void testNodeAttachedOnlyThroughAfterIsCompiled() throws Exception
    {
        var result = Flow.from(() -> 1).name("a").pipe(i -> i + 1).name("b").collect("result");
        var log = Flow.from(() -> "log").name("log-source").sink(s -> {}).name("log");
        log.after(result);

        var flow = Compiler.compile(List.of(result));

        var order = names(flow);
        Assertions.assertTrue(order.containsAll(List.of("log-source", "log")), order.toString());
        Assertions.assertTrue(order.indexOf("log") > order.indexOf("b"), order.toString());
    }

    @Test
    void testCompilationIsDeterministic() throws Exception
    {
        Supplier<Node> build = () -> {
            var a = Flow.from(() -> 1).name("a");
            var b = Flow.from(() -> 2).name("b");
            var c = Flow.from(() -> 3).name("c");
            var ab = a.join(b, Integer::sum).name("ab");
            var stream = c.pipe(i -> List.of(i, i)).name("list").stream(IterableGenerator::new).name("gen").join(ab, Integer::sum).name("joined");
            return stream.accumulate().name("acc").join(ab, List::of).name("result");
        };

        var first = names(Compiler.compile(List.of(build.get())));
        for (int i = 0; i < 20; i++)
            Assertions.assertEquals(first, names(Compiler.compile(List.of(build.get()))));
    }

    @Test
    void testStepKinds() throws Exception
    {
        var key = Input.key(Integer.class);
        var read = Flow.from(key).name("read");
        var extract = Flow.from(() -> 2).name("extract");
        var combine = read.join(extract, Integer::sum).name("combine");
        var collect = combine.collect("collected");
        var generate = combine.pipe(i -> List.of(i)).name("transform").stream(IterableGenerator::new).name("generate");
        generate.sink(i -> {}).name("stream-load");
        var accumulate = generate.accumulate().name("accumulate");
        var load = accumulate.sink(c -> {}).name("load");

        var flow = Compiler.compile(List.of(collect, load));

        Map<String, Step> steps = new HashMap<>();
        flow.steps().forEach((id, step) -> id.name().ifPresent(name -> steps.put(name, step)));
        Assertions.assertInstanceOf(Step.ReadInput.class, steps.get("read"));
        Assertions.assertEquals(key, ((Step.ReadInput) steps.get("read")).key());
        Assertions.assertInstanceOf(Step.Extract.class, steps.get("extract"));
        Assertions.assertInstanceOf(Step.Combine.class, steps.get("combine"));
        Assertions.assertEquals(List.of(id(flow, "read"), id(flow, "extract")), steps.get("combine").inputs());
        Assertions.assertInstanceOf(Step.Transform.class, steps.get("transform"));
        Assertions.assertInstanceOf(Step.Generate.class, steps.get("generate"));
        Assertions.assertInstanceOf(Step.Load.class, steps.get("stream-load"));
        Assertions.assertInstanceOf(Step.Accumulate.class, steps.get("accumulate"));
        Assertions.assertInstanceOf(Step.Load.class, steps.get("load"));
        Assertions.assertTrue(flow.steps().values().stream().anyMatch(s -> s instanceof Step.Collect(_, var identifier, _) && identifier.equals("collected")));

        Assertions.assertEquals(id(flow, "generate"), flow.generatorOf(id(flow, "stream-load")).orElseThrow());
        Assertions.assertEquals(id(flow, "generate"), flow.generatorOf(id(flow, "generate")).orElseThrow());
        Assertions.assertTrue(flow.generatorOf(id(flow, "accumulate")).isEmpty());
        Assertions.assertEquals(2, flow.consumersOf(id(flow, "combine")));
    }

    /* What the parallel scheduler waits for: a slot in the same scope, a slot in an enclosing scope, or a whole stream */
    @Test
    void testRequirementsAreClassifiedByTheScopeTheyReach() throws Exception
    {
        var factor = Flow.from(() -> 2).name("factor");
        var items = Flow.from(() -> List.of(1, 2)).name("items");
        var first = items.stream(IterableGenerator::new).name("gen-1").pipe(i -> i).name("pipe-1");
        var joined = first.join(factor, (i, f) -> i * f).name("joined");
        var second = Flow.from(() -> List.of(3)).name("items-2").stream(IterableGenerator::new).name("gen-2").pipe(i -> i).name("pipe-2");
        second.after(first);
        var accumulated = joined.accumulate().name("acc");
        accumulated.after(first);
        var audit = Flow.from(() -> "done").name("audit");
        audit.after(first);
        var acc2 = second.accumulate().name("acc-2");

        var flow = Compiler.compile(List.of(accumulated, acc2, audit));

        Assertions.assertEquals(List.of(new Requirement.SameScope(id(flow, "items"), true)), flow.requirements().get(id(flow, "gen-1")));
        Assertions.assertEquals(List.of(new Requirement.SameScope(id(flow, "gen-1"), true)), flow.requirements().get(id(flow, "pipe-1")));
        Assertions.assertEquals(
            List.of(new Requirement.SameScope(id(flow, "pipe-1"), true), new Requirement.Enclosing(id(flow, "factor"), true)),
            flow.requirements().get(id(flow, "joined"))
        );
        Assertions.assertEquals(
            List.of(new Requirement.SameScope(id(flow, "gen-2"), true), new Requirement.StreamClosed(id(flow, "pipe-1"), id(flow, "gen-1"))),
            flow.requirements().get(id(flow, "pipe-2"))
        );
        Assertions.assertEquals(
            List.of(new Requirement.StreamClosed(id(flow, "joined"), id(flow, "gen-1")), new Requirement.StreamClosed(id(flow, "pipe-1"), id(flow, "gen-1"))),
            flow.requirements().get(id(flow, "acc"))
        );
        Assertions.assertEquals(List.of(new Requirement.StreamClosed(id(flow, "pipe-1"), id(flow, "gen-1"))), flow.requirements().get(id(flow, "audit")));
    }

    private static void assertCycleRejected(Supplier<Node> graph)
    {
        Node node = graph.get();
        Assertions.assertTimeoutPreemptively(Duration.ofSeconds(1), () -> Assertions.assertThrows(CompilationException.class, () -> Compiler.compile(List.of(node))));
    }

    /**
     * Checks that every step comes after the steps it requires, within a segment and across units.
     */
    private static void assertRespectsRequirements(CompiledFlow flow)
    {
        Map<NodeId, Integer> position = new HashMap<>();
        for (Unit unit : flow.order())
        {
            switch (unit) {
                case Unit.Single(var step) -> position.put(step, position.size());
                case Unit.Segment(var generator, var steps) -> {
                    position.put(generator, position.size());
                    steps.forEach(step -> position.put(step, position.size()));
                }
            }
        }

        Assertions.assertEquals(flow.steps().keySet(), position.keySet());
        flow.requirements().forEach((step, required) -> required.forEach(r -> Assertions.assertTrue(
            position.get(r.step()) < position.get(step),
            step + " comes before its requirement " + r
        )));
    }

    private static List<String> names(CompiledFlow flow)
    {
        return flow.order().stream()
            .map(unit -> switch (unit) {
                case Unit.Single(var step) -> name(step);
                case Unit.Segment(var generator, var steps) -> Stream.concat(Stream.of(generator), steps.stream())
                    .map(CompilerTest::name)
                    .collect(Collectors.joining(",", "[", "]"))
                ;
            })
            .toList()
        ;
    }

    private static String name(NodeId id)
    {
        return id.name().orElse("?");
    }

    private static NodeId id(CompiledFlow flow, String name)
    {
        return flow.steps().keySet().stream()
            .filter(id -> id.name().filter(name::equals).isPresent())
            .findFirst()
            .orElseThrow()
        ;
    }
}
