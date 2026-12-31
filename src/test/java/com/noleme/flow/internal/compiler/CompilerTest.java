package com.noleme.flow.internal.compiler;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Window;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.internal.execution.Outcome;
import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.execution.StepExecution;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Requirement;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.model.Unit;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.node.Node;
import com.noleme.flow.stream.StreamGenerator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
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

    /* The branches that a step depends on must not be listed as all of their possible combinations: there would be 2^30 of them here */
    @Test
    void testStackedBranchesCompileInLinearTime()
    {
        var given = Flow.from(() -> 0);
        FlowOut<Integer> current = given;
        for (int i = 0; i < 30; i++)
            current = current.join(failing(given).or(failing(given)), Math::max);
        Node last = current.orElse(() -> 1).name("last");

        var flow = Assertions.assertTimeoutPreemptively(Duration.ofSeconds(1), () -> Compiler.compile(List.of(last)));

        /* Each of the 30 levels counts as a single branch, which is used if either of the two branches that it merges is */
        Assertions.assertEquals(List.of(30), flow.branches().get(id(flow, "last")).stream().map(Set::size).toList());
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

    /* To wait for a stream, a node waits for its accumulator */
    @Test
    void testFlowWaitingForAStream() throws Exception
    {
        var stream = Flow.from(() -> List.of(1, 2)).name("items").stream(IterableGenerator::new).name("gen").pipe(i -> i).name("pipe");
        var acc = stream.accumulate().name("acc");
        var after = Flow.from(() -> 2).name("later").waitFor(acc).name("wait").sink(i -> {}).name("later-sink");

        var flow = Compiler.compile(List.of(acc, after));

        var order = names(flow);
        Assertions.assertTrue(order.indexOf("[gen,pipe]") < order.indexOf("acc"), order.toString());
        Assertions.assertTrue(order.indexOf("acc") < order.indexOf("wait"), order.toString());
        assertRespectsRequirements(flow);
    }

    @Test
    void testStreamWaitingForAStream() throws Exception
    {
        var first = Flow.from(() -> List.of(1, 2)).name("items-1").stream(IterableGenerator::new).name("gen-1").pipe(i -> i).name("pipe-1");
        var acc1 = first.accumulate().name("acc-1");
        var second = Flow.from(() -> List.of(3, 4)).name("items-2").waitFor(acc1).name("wait").stream(IterableGenerator::new).name("gen-2");
        var acc2 = second.pipe(i -> i).name("pipe-2").accumulate().name("acc-2");

        var flow = Compiler.compile(List.of(acc1, acc2));

        var order = names(flow);
        Assertions.assertTrue(order.indexOf("[gen-1,pipe-1]") < order.indexOf("acc-1"), order.toString());
        Assertions.assertTrue(order.indexOf("acc-1") < order.indexOf("[gen-2,pipe-2]"), order.toString());
        assertRespectsRequirements(flow);
    }

    /* waitFor creates the waiting node: only a stream that waits for what its own items feed closes a cycle */
    @Test
    void testCyclesAreRejected()
    {
        assertCycleRejected(() -> {
            var stream = Flow.from(() -> List.of(1)).stream(IterableGenerator::new);
            return stream.waitFor(stream.accumulate()).accumulate();
        });
        assertCycleRejected(() -> {
            var stream = Flow.from(() -> List.of(1)).stream(IterableGenerator::new);
            var sink = stream.pipe(i -> i).accumulate().pipe(Collection::size).sink(size -> {});
            return stream.pipe(i -> i).waitFor(sink).accumulate();
        });
        assertCycleRejected(() -> {
            var a = Flow.from(() -> List.of(1)).stream(IterableGenerator::new);
            var b = Flow.from(() -> List.of(2)).stream(IterableGenerator::new);
            var accumulatedB = b.waitFor(a.accumulate()).accumulate();
            return a.waitFor(accumulatedB).accumulate();
        });
        /* Its items read what waits for all of them */
        assertCycleRejected(() -> {
            var stream = Flow.from(() -> List.of(1)).stream(IterableGenerator::new);
            var after = Flow.from(() -> 1).waitFor(stream);
            return stream.join(after, Integer::sum).accumulate();
        });
    }

    /* From outside of a stream, waiting for one of its steps is to wait for all of its items */
    @Test
    void testWaitingForAStreamStep()
    {
        var outer = Flow.from(() -> List.of(List.of(1))).stream(IterableGenerator::new).name("outer");
        var inner = outer.stream(IterableGenerator::new).name("inner").pipe(i -> i).name("pipe");
        var item = outer.waitFor(inner).name("item-wait");
        var root = Flow.from(() -> 1).name("source").waitFor(inner).name("root-wait");

        var flow = Compiler.compile(List.of(inner, item, root));

        var steps = flow.steps().keySet().stream().filter(id -> id.name().isPresent()).collect(Collectors.toMap(id -> id.name().orElseThrow(), id -> id));
        Assertions.assertTrue(flow.requirements().get(steps.get("item-wait")).contains(new Requirement.StreamClosed(steps.get("pipe"), steps.get("inner"))));
        Assertions.assertTrue(flow.requirements().get(steps.get("root-wait")).contains(new Requirement.StreamClosed(steps.get("pipe"), steps.get("outer"))));
    }

    @Test
    void testWaitingForAStepOfAStreamNextToItsOwnIsRejected()
    {
        var generator = Flow.from(() -> List.of(1)).stream(IterableGenerator::new).name("gen");
        var fromAnotherStream = Flow.from(() -> List.of(2)).stream(IterableGenerator::new).waitFor(generator).accumulate();

        var rejected = Assertions.assertThrows(CompilationException.class, () -> Compiler.compile(List.of(generator.accumulate(), fromAnotherStream)));
        Assertions.assertTrue(rejected.getMessage().contains("waits for gen"), rejected.getMessage());
    }

    /* A node attached only through waitFor() isn't reached through data edges */
    @Test
    void testNodeAttachedOnlyThroughWaitForIsCompiled() throws Exception
    {
        var result = Flow.from(() -> 1).name("a").pipe(i -> i + 1).name("b").collect("result");
        var log = Flow.from(() -> "log").name("log-source").waitFor(result).name("wait").sink(s -> {}).name("log");

        var flow = Compiler.compile(List.of(result));

        var order = names(flow);
        Assertions.assertTrue(order.containsAll(List.of("log-source", "wait", "log")), order.toString());
        Assertions.assertTrue(order.indexOf("wait") > order.indexOf("b"), order.toString());
        assertRespectsRequirements(flow);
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
        var accumulated = joined.accumulate().name("acc");
        var audit = Flow.from(() -> "done").name("audit").waitFor(accumulated).name("audit-wait");
        var acc2 = first.waitFor(factor).name("item-wait").accumulate().name("acc-2");

        var flow = Compiler.compile(List.of(accumulated, acc2, audit));

        Assertions.assertEquals(List.of(new Requirement.SameScope(id(flow, "items"))), flow.requirements().get(id(flow, "gen-1")));
        Assertions.assertEquals(List.of(new Requirement.SameScope(id(flow, "gen-1"))), flow.requirements().get(id(flow, "pipe-1")));
        Assertions.assertEquals(
            List.of(new Requirement.SameScope(id(flow, "pipe-1")), new Requirement.Enclosing(id(flow, "factor"), Optional.empty())),
            flow.requirements().get(id(flow, "joined"))
        );
        Assertions.assertEquals(
            List.of(new Requirement.SameScope(id(flow, "pipe-1")), new Requirement.Enclosing(id(flow, "factor"), Optional.empty())),
            flow.requirements().get(id(flow, "item-wait"))
        );
        Assertions.assertEquals(List.of(new Requirement.StreamClosed(id(flow, "joined"), id(flow, "gen-1"))), flow.requirements().get(id(flow, "acc")));
        Assertions.assertEquals(
            List.of(new Requirement.SameScope(id(flow, "audit")), new Requirement.SameScope(id(flow, "acc"))),
            flow.requirements().get(id(flow, "audit-wait"))
        );
    }

    /* An inner stream's segment nests in its outer segment, its accumulator after it, in the outer item's scope */
    @Test
    void testTwoLevels() throws Exception
    {
        var size = Flow.from(() -> List.of(List.of(1, 2))).name("items")
            .stream(IterableGenerator::new).name("gen-1")
            .pipe(list -> list).name("pipe-1")
            .stream(IterableGenerator::new).name("gen-2")
            .pipe(i -> i).name("pipe-2")
            .accumulate().name("acc-2")
            .pipe(Collection::size).name("size")
            .accumulate().name("acc-1")
        ;

        var flow = Compiler.compile(List.of(size));

        Assertions.assertEquals(List.of("items", "[gen-1,pipe-1,[gen-2,pipe-2],acc-2,size]", "acc-1"), names(flow));
        Assertions.assertEquals(Optional.of(id(flow, "gen-2")), flow.generatorOf(id(flow, "pipe-2")));
        Assertions.assertEquals(Optional.of(id(flow, "gen-1")), flow.generatorOf(id(flow, "acc-2")));
        Assertions.assertEquals(Optional.of(id(flow, "gen-1")), flow.enclosingOf(id(flow, "gen-2")));
        Assertions.assertEquals(Optional.empty(), flow.enclosingOf(id(flow, "gen-1")));
        Assertions.assertTrue(flow.nests());
        Assertions.assertEquals(List.of(new Requirement.SameScope(id(flow, "pipe-1"))), flow.requirements().get(id(flow, "gen-2")));
        Assertions.assertEquals(List.of(new Requirement.StreamClosed(id(flow, "pipe-2"), id(flow, "gen-2"))), flow.requirements().get(id(flow, "acc-2")));
        Assertions.assertEquals(List.of(new Requirement.StreamClosed(id(flow, "size"), id(flow, "gen-1"))), flow.requirements().get(id(flow, "acc-1")));
        assertRespectsRequirements(flow);
    }

    /* Each requirement on an enclosing scope names the level it reaches */
    @Test
    void testThreeLevelsJoinedToEachEnclosingLevel() throws Exception
    {
        List<List<List<String>>> tree = List.of(List.of(List.of("a")));
        var factor = Flow.from(() -> 2).name("factor");
        var directories = Flow.from(() -> tree).name("tree").stream(IterableGenerator::new).name("directories");
        var files = directories.stream(IterableGenerator::new).name("files");
        var all = files.stream(IterableGenerator::new).name("lines")
            .join(factor, (line, f) -> line.repeat(f)).name("with-factor")
            .join(directories, (line, directory) -> line + directory.size()).name("with-directory")
            .join(files, (line, file) -> line + file.size()).name("with-file")
            .accumulate().name("per-file")
            .accumulate().name("per-directory")
            .accumulate().name("all")
        ;

        var flow = Compiler.compile(List.of(all));

        var order = names(flow);
        Assertions.assertTrue(order.contains("[directories,[files,[lines,with-factor,with-directory,with-file],per-file],per-directory]"), order.toString());
        Assertions.assertEquals("all", order.getLast());
        Assertions.assertEquals(
            List.of(new Requirement.SameScope(id(flow, "lines")), new Requirement.Enclosing(id(flow, "factor"), Optional.empty())),
            flow.requirements().get(id(flow, "with-factor"))
        );
        Assertions.assertEquals(
            List.of(new Requirement.SameScope(id(flow, "with-factor")), new Requirement.Enclosing(id(flow, "directories"), Optional.of(id(flow, "directories")))),
            flow.requirements().get(id(flow, "with-directory"))
        );
        Assertions.assertEquals(
            List.of(new Requirement.SameScope(id(flow, "with-directory")), new Requirement.Enclosing(id(flow, "files"), Optional.of(id(flow, "files")))),
            flow.requirements().get(id(flow, "with-file"))
        );
        Assertions.assertEquals(Optional.of(id(flow, "files")), flow.enclosingOf(id(flow, "lines")));
        Assertions.assertEquals(Optional.of(id(flow, "directories")), flow.enclosingOf(id(flow, "files")));
        assertRespectsRequirements(flow);
    }

    /* Two branches of one item rejoin within it */
    @Test
    void testJoinWithinAnItem() throws Exception
    {
        var items = Flow.from(() -> List.of(1, 2)).name("items").stream(IterableGenerator::new).name("gen");
        var joined = items.pipe(i -> i * 10).name("left")
            .join(items.pipe(i -> i + 1).name("right"), Integer::sum).name("joined")
            .accumulate().name("acc")
        ;

        var flow = Compiler.compile(List.of(joined));

        var segment = names(flow).stream().filter(n -> n.startsWith("[gen")).findFirst().orElseThrow();
        Assertions.assertTrue(segment.endsWith(",joined]"), segment);
        Assertions.assertEquals(Optional.of(id(flow, "gen")), flow.generatorOf(id(flow, "joined")));
        Assertions.assertEquals(
            List.of(new Requirement.SameScope(id(flow, "left")), new Requirement.SameScope(id(flow, "right"))),
            flow.requirements().get(id(flow, "joined"))
        );
        assertRespectsRequirements(flow);
    }

    /* A join called on the enclosing side runs in the inner scope */
    @Test
    void testJoinFromTheEnclosingSide() throws Exception
    {
        var items = Flow.from(() -> List.of(1, 2)).name("items").stream(IterableGenerator::new).name("gen");
        var joined = Flow.from(() -> 10).name("ten").join(items, Integer::sum).name("joined").accumulate().name("acc");

        var flow = Compiler.compile(List.of(joined));

        Assertions.assertEquals(Optional.of(id(flow, "gen")), flow.generatorOf(id(flow, "joined")));
        Assertions.assertEquals(
            List.of(new Requirement.Enclosing(id(flow, "ten"), Optional.empty()), new Requirement.SameScope(id(flow, "gen"))),
            flow.requirements().get(id(flow, "joined"))
        );
        assertRespectsRequirements(flow);
    }

    @Test
    void testOperationsAtAWrongDepthAreRejected()
    {
        assertRejected("accumulates", () -> Flow.from(() -> 1).name("one").accumulate());
        assertRejected("collects", () -> Flow.from(() -> List.of(1)).stream(IterableGenerator::new).collect());
        assertRejected("collects pipe(CompilerTest.java:", () -> Flow.from(() -> List.of(1)).stream(IterableGenerator::new).pipe(i -> i).name("pipe").sample("item").accumulate());
        assertRejected("as \"item\"", () -> Flow.from(() -> List.of(1)).stream(IterableGenerator::new).pipe(i -> i).sample("item").accumulate());
        assertRejected("joins", () -> {
            var left = Flow.from(() -> List.of(1)).stream(IterableGenerator::new);
            var right = Flow.from(() -> List.of(2)).stream(IterableGenerator::new);
            return left.join(right, Integer::sum).accumulate();
        });
        assertRejected("joins", () -> {
            var outer = Flow.from(() -> List.of(List.of(1))).stream(IterableGenerator::new);
            var left = outer.stream(IterableGenerator::new);
            var right = outer.stream(IterableGenerator::new);
            return left.join(right, Integer::sum).accumulate().accumulate();
        });
        assertRejected("waits for", () -> {
            var outer = Flow.from(() -> List.of(List.of(1))).stream(IterableGenerator::new);
            var first = outer.stream(IterableGenerator::new).pipe(i -> i);
            var second = outer.stream(IterableGenerator::new).waitFor(first);
            return second.accumulate().accumulate();
        });
    }

    /* An inner item waits for the accumulator of its own stream, which waits for that stream to close */
    @Test
    void testCycleThroughANestedStreamIsRejected()
    {
        assertCycleRejected(() -> {
            var outer = Flow.from(() -> List.of(List.of(1))).stream(IterableGenerator::new);
            var inner = outer.stream(IterableGenerator::new);
            var accumulated = inner.pipe(i -> i).accumulate();
            return inner.waitFor(accumulated).accumulate().accumulate();
        });
    }

    @Test
    void testNestedCompilationIsDeterministic() throws Exception
    {
        Supplier<Node> build = () -> {
            var factor = Flow.from(() -> 2).name("factor");
            var outer = Flow.from(() -> List.of(List.of(1, 2), List.of(3))).name("lists").stream(IterableGenerator::new).name("outer");
            var sizes = outer.pipe(List::size).name("size");
            var inner = outer.stream(IterableGenerator::new).name("inner")
                .join(sizes, (i, s) -> i * s).name("scaled")
                .join(factor, (i, f) -> i * f).name("doubled")
            ;
            var log = inner.sink(i -> {}).name("log");
            return inner.waitFor(log).name("logged").accumulate().name("per-list").join(sizes, List::of).name("pair").accumulate().name("all");
        };

        var first = names(Compiler.compile(List.of(build.get())));
        for (int i = 0; i < 20; i++)
            Assertions.assertEquals(first, names(Compiler.compile(List.of(build.get()))));
        assertRespectsRequirements(Compiler.compile(List.of(build.get())));
    }

    /* The step that ends the stream is one of the signal's stream, and it only completes on a match */
    @Test
    void testUntilGroupsTheStreamAndItsSignal() throws Exception
    {
        var control = stream("control").pipe(i -> i).name("signal");
        var total = stream("gen").until(control, i -> i == 0).pipe(i -> i).name("pipe").accumulate().name("acc");

        var flow = Compiler.compile(List.of(total));

        Assertions.assertEquals(List.of("{[gen,pipe],[control,signal,?]}", "acc"), names(flow));
        Assertions.assertEquals(List.of(id(flow, "gen")), List.copyOf(flow.stops().values()));
        Assertions.assertEquals(Map.of(id(flow, "control"), List.of(id(flow, "gen"))), flow.users());
        assertRespectsRequirements(flow);

        var stop = flow.steps().get(flow.stops().keySet().iterator().next());
        Assertions.assertEquals(List.of(id(flow, "signal")), stop.inputs());
        var slot = new Slot(stop.id(), Scope.ROOT);
        Assertions.assertInstanceOf(Outcome.Completed.class, StepExecution.execute(stop, slot, List.of(0), Input.empty(), Optional.empty()));
        Assertions.assertInstanceOf(Outcome.Interrupted.class, StepExecution.execute(stop, slot, List.of(1), Input.empty(), Optional.empty()));
    }

    /* The join doesn't wait for the other stream, and isn't a consumer of its values */
    @Test
    void testLatestGroupsTheTwoStreams() throws Exception
    {
        var status = stream("carrier").pipe(i -> i).name("status");
        var total = stream("gen").join(Window.soFar(status), (i, latest) -> i + latest.orElse(0)).name("joined").accumulate().name("acc");

        var flow = Compiler.compile(List.of(total));

        Assertions.assertEquals(List.of("{[gen,joined],[carrier,status]}", "acc"), names(flow));
        var step = Assertions.assertInstanceOf(Step.CombineSoFar.class, flow.steps().get(id(flow, "joined")));
        Assertions.assertEquals(id(flow, "status"), step.latest());
        Assertions.assertEquals(List.of(new Requirement.SameScope(id(flow, "gen"))), flow.requirements().get(id(flow, "joined")));
        Assertions.assertEquals(0, flow.consumersOf(id(flow, "status")));
        Assertions.assertEquals(List.of(), flow.dependents().get(id(flow, "status")));
        Assertions.assertEquals(Map.of(id(flow, "carrier"), List.of(id(flow, "gen"))), flow.users());
        assertRespectsRequirements(flow);
    }

    /* A relation is found from either of its ends */
    @Test
    void testRelatedStreamsAreFoundFromAnyNode()
    {
        var control = stream("control");
        var status = stream("carrier");
        var total = stream("gen").until(control, i -> i == 0).join(Window.soFar(status), (i, _) -> i).name("joined").accumulate().name("acc");

        for (Node node : List.of(control, status, total))
            Assertions.assertEquals(6, Compiler.compile(List.of(node)).steps().size());
    }

    /* A stream related to no other keeps its shape, one that ends itself included */
    @Test
    void testAStreamOnItsOwnStaysASegment() throws Exception
    {
        var gen = stream("gen");
        gen.until(gen, i -> i == 0);
        var acc = gen.pipe(i -> i).name("pipe").accumulate().name("acc");

        var flow = Compiler.compile(List.of(acc));

        var segment = Assertions.assertInstanceOf(Unit.Segment.class, flow.order().getFirst());
        Assertions.assertEquals(id(flow, "gen"), segment.generator());
        Assertions.assertEquals(List.of(id(flow, "gen")), List.copyOf(flow.stops().values()));
        Assertions.assertEquals(Map.of(), flow.users());

        var alone = Compiler.compile(List.of(stream("gen").pipe(i -> i).name("pipe").accumulate().name("acc")));
        Assertions.assertEquals(List.of("[gen,pipe]", "acc"), names(alone));
        Assertions.assertEquals(Map.of(), alone.stops());
    }

    /* Streams related through another one are one group, others aren't, and two builds give the same order */
    @Test
    void testGroupsAreConnectedStreams() throws Exception
    {
        Supplier<Node> build = () -> {
            var control = stream("control");
            var a = stream("a").until(control, i -> i == 0).accumulate().name("acc-a");
            var b = stream("b").until(control, i -> i == 0).join(Window.soFar(stream("c")), (i, _) -> i).name("joined").accumulate().name("acc-b");
            var d = stream("d").join(Window.soFar(stream("e")), (i, _) -> i).name("other").accumulate().name("acc-d");
            var f = stream("f").accumulate().name("acc-f");
            return a.join(b, List::of).name("ab").join(d, List::of).name("abd").join(f, List::of).name("all");
        };

        var flow = Compiler.compile(List.of(build.get()));
        var order = names(flow);

        Assertions.assertEquals(
            List.of(Set.of("a", "b", "c", "control"), Set.of("d", "e")),
            flow.order().stream()
                .filter(Unit.Group.class::isInstance)
                .map(group -> Unit.segments(List.of(group)).map(segment -> name(segment.generator())).collect(Collectors.toSet()))
                .sorted(Comparator.comparing(group -> -group.size()))
                .toList()
        );
        Assertions.assertTrue(order.contains("[f]"), order::toString);
        assertRespectsRequirements(flow);
        for (int i = 0; i < 20; i++)
            Assertions.assertEquals(order, names(Compiler.compile(List.of(build.get()))));
    }

    /* The group comes after what any of its streams needs, and before what needs any of them */
    @Test
    void testAGroupIsOrderedAsAWhole() throws Exception
    {
        var first = stream("first").accumulate().name("first-acc");
        var control = first.stream(IterableGenerator::new).name("control");
        var acc = stream("gen").until(control, i -> i == 0).accumulate().name("acc");
        var last = Flow.from(() -> 1).name("one").waitFor(acc).name("last");

        var flow = Compiler.compile(List.of(last));

        var order = names(flow);
        var group = order.stream().filter(name -> name.startsWith("{")).findFirst().orElseThrow();
        Assertions.assertTrue(order.indexOf("first-acc") < order.indexOf(group), order::toString);
        Assertions.assertTrue(order.indexOf(group) < order.indexOf("acc"), order::toString);
        Assertions.assertTrue(order.indexOf("acc") < order.indexOf("last"), order::toString);
        assertRespectsRequirements(flow);

        /* The signal's stream needs the stream it ends to have closed */
        assertCycleRejected(() -> {
            var gen = stream("gen");
            gen.until(gen.accumulate().stream(IterableGenerator::new), i -> i == 0);
            return gen;
        });
    }

    @Test
    void testSideOnlyStreams()
    {
        Assertions.assertTrue(servesGen(_ -> {}));
        /* Steps that nothing outside of the relation makes use of keep it a plain stream */
        Assertions.assertFalse(servesGen(control -> control.sink(_ -> {})));
        Assertions.assertFalse(servesGen(control -> control.pipe(i -> i)));
        Assertions.assertFalse(servesGen(control -> control.accumulate()));
        Assertions.assertFalse(servesGen(control -> control.stream(i -> new IterableGenerator<>(List.of(i))).sink(_ -> {})));
        /* A stream that also ends itself still serves the other */
        Assertions.assertTrue(servesGen(control -> control.until(control, i -> i == 1)));
        /* So does one that serves another side-only stream too */
        Assertions.assertTrue(servesGen(control -> stream("other").until(control, i -> i == 1).sink(_ -> {})));
    }

    /* A signal may come from an accumulation within the item: the stream it closed runs in that item */
    @Test
    void testASignalComputedFromANestedStream()
    {
        var control = stream("control");
        var size = control.stream(i -> new IterableGenerator<>(List.of(i))).name("inner").accumulate().name("size");
        var flow = Compiler.compile(List.of(stream("gen").until(size, items -> items.isEmpty()).sink(_ -> {})));

        Assertions.assertEquals(Map.of(id(flow, "control"), List.of(id(flow, "gen"))), flow.users());
    }

    @Test
    void testStreamsThatOnlyServeEachOtherAreRejected()
    {
        assertRejected("None of the streams", () -> {
            var a = stream("a");
            var b = stream("b").until(a, i -> i == 0);
            return a.until(b, i -> i == 0);
        });

        var a = stream("a");
        var b = stream("b").until(a, i -> i == 0);
        a.until(b, i -> i == 0).sink(_ -> {});
        var flow = Compiler.compile(List.of(a));
        Assertions.assertEquals(Map.of(id(flow, "b"), List.of(id(flow, "a"))), flow.users());
    }

    @Test
    void testRelationsOutsideOfTwoRootStreamsAreRejected()
    {
        assertRejected("signal", () -> stream("gen").until(Flow.from(() -> 1).name("signal"), i -> i == 0));
        assertRejected("doesn't run in a stream", () -> stream("gen").until(stream("control").accumulate(), Collection::isEmpty));
        assertRejected("started from the items of another", () -> stream("gen").until(nested(stream("control")), i -> i == 0));
        assertRejected("started from the items of another", () -> nested(stream("outer")).until(stream("control"), i -> i == 0));
        assertRejected("joins single", () -> Flow.from(() -> 1).name("single").join(Window.soFar(stream("other")), (i, _) -> i));
        assertRejected("last value so far of single", () -> stream("gen").join(Window.soFar(Flow.from(() -> 1).name("single")), (i, _) -> i));
        assertRejected("started from the items of another", () -> stream("gen").join(Window.soFar(nested(stream("other"))), (i, _) -> i));
        assertRejected("started from the items of another", () -> nested(stream("outer")).join(Window.soFar(stream("other")), (i, _) -> i));
        assertRejected("join it directly", () -> {
            var gen = stream("gen");
            return gen.join(Window.soFar(gen.pipe(i -> i)), (i, _) -> i);
        });
    }

    private static FlowOut<Integer> failing(FlowOut<Integer> given)
    {
        return given.pipe(i -> i / 0).failures().pipe(_ -> 1);
    }

    private static StreamGenerator<?, Integer> stream(String name)
    {
        return Flow.<Integer>stream(() -> new IterableGenerator<>(List.of(1, 2))).name(name);
    }

    private static StreamGenerator<Integer, Integer> nested(FlowOut<Integer> outer)
    {
        return outer.stream(i -> new IterableGenerator<>(List.of(i)));
    }

    /**
     * @param use what else is bound to the stream that ends another one
     * @return whether that stream only serves the other
     */
    private static boolean servesGen(Consumer<StreamGenerator<?, Integer>> use)
    {
        var control = stream("control");
        var gen = stream("gen").until(control, i -> i == 0);
        gen.sink(_ -> {});
        use.accept(control);

        var flow = Compiler.compile(List.of(gen));
        return flow.users().getOrDefault(id(flow, "control"), List.of()).contains(id(flow, "gen"));
    }

    private static void assertRejected(String message, Supplier<Node> graph)
    {
        Node node = graph.get();
        var thrown = Assertions.assertThrows(CompilationException.class, () -> Compiler.compile(List.of(node)));
        Assertions.assertTrue(thrown.getMessage().contains(message), thrown.getMessage());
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
        flatten(flow.order()).forEach(step -> position.put(step, position.size()));

        Assertions.assertEquals(flow.steps().keySet(), position.keySet());
        flow.requirements().forEach((step, required) -> required.forEach(r -> Assertions.assertTrue(
            position.get(r.step()) < position.get(step),
            step + " comes before its requirement " + r
        )));
    }

    /**
     * Every step in the order in which a walk of the units first meets it: a segment's generator, then its units.
     */
    private static Stream<NodeId> flatten(List<Unit> units)
    {
        return units.stream().flatMap(unit -> switch (unit) {
            case Unit.Single(var step) -> Stream.of(step);
            case Unit.Segment(var generator, var inner) -> Stream.concat(Stream.of(generator), flatten(inner));
            case Unit.Group(var segments) -> flatten(List.copyOf(segments));
        });
    }

    /**
     * The order as names, a segment as its generator then its units, in brackets: {@code [gen,pipe,[inner,leaf],acc]},
     * and a group as its segments, in braces: {@code {[gen,pipe],[control]}}.
     */
    private static List<String> names(CompiledFlow flow)
    {
        return flow.order().stream()
            .map(CompilerTest::name)
            .toList()
        ;
    }

    private static String name(Unit unit)
    {
        return switch (unit) {
            case Unit.Single(var step) -> name(step);
            case Unit.Segment(var generator, var units) -> Stream.concat(Stream.of(name(generator)), units.stream().map(CompilerTest::name))
                .collect(Collectors.joining(",", "[", "]"))
            ;
            case Unit.Group(var segments) -> segments.stream().map(CompilerTest::name).collect(Collectors.joining(",", "{", "}"));
        };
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
