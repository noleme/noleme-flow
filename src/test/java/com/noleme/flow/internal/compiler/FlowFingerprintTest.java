package com.noleme.flow.internal.compiler;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Pipe;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.node.Node;
import com.noleme.flow.state.StepId;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Ranks and fingerprints mean the same thing in every build of a flow, unlike the ids they stand for.
 */
class FlowFingerprintTest
{
    @Test
    void testTwoBuildsOfTheSameGraphMatch()
    {
        var first = compile(branches());
        var second = compile(branches());

        Assertions.assertNotEquals(first.steps().keySet(), second.steps().keySet());
        Assertions.assertEquals(names(first), names(second));
        Assertions.assertEquals(first.fingerprint(), second.fingerprint());
    }

    /* Each step has a rank, from 0, and no two share one */
    @Test
    void testRanksCoverEveryStep()
    {
        var flow = compile(branches());

        Assertions.assertEquals(flow.steps().keySet(), flow.ranks().keySet());
        Assertions.assertEquals(
            List.copyOf(flow.steps().keySet()).size(),
            flow.ranks().values().stream().map(StepId::rank).filter(rank -> rank >= 0 && rank < flow.steps().size()).distinct().count()
        );
    }

    @Test
    void testActorsAndNamesAreNotPartOfTheShape()
    {
        Assertions.assertEquals(
            fingerprint(() -> Flow.from(() -> 1).pipe(i -> i + 1)),
            fingerprint(() -> Flow.from(() -> "a").pipe(s -> s + "b").name("b"))
        );
    }

    @Test
    void testEachDifferenceOfShapeChangesTheFingerprint()
    {
        List<Supplier<Node>> shapes = List.of(
            () -> Flow.from(() -> 1).pipe(i -> i),
            /* Another kind of step */
            () -> Flow.from(() -> 1).sink(_ -> {}),
            /* Another input: a chain, or two branches */
            () -> Flow.from(() -> 1).pipe(i -> i).pipe(i -> i),
            () -> {
                var source = Flow.from(() -> 1);
                source.pipe(i -> i);
                return source.pipe(i -> i);
            },
            /* A join, and the same one with its inputs swapped */
            () -> {
                var source = Flow.from(() -> 1);
                return source.join(source.pipe(i -> i), Integer::sum);
            },
            () -> {
                var source = Flow.from(() -> 1);
                return source.pipe(i -> i).join(source, Integer::sum);
            },
            /* The latest value of a step, or of the next one, over the same steps */
            () -> {
                var other = Flow.stream(() -> Next::<Integer>end);
                other.pipe(i -> i).sink(_ -> {});
                return withLatest(Flow.stream(() -> Next::<Integer>end), other);
            },
            () -> {
                var next = Flow.stream(() -> Next::<Integer>end).pipe(i -> i);
                next.sink(_ -> {});
                return withLatest(Flow.stream(() -> Next::<Integer>end), next);
            },
            /* A signal that ends the other stream, or its own, over the same steps */
            () -> {
                var other = Flow.stream(() -> Next::<Integer>end);
                return withLatest(Flow.stream(() -> Next::<Integer>end).until(other, i -> i == 0), other);
            },
            () -> {
                var other = Flow.stream(() -> Next::<Integer>end);
                return withLatest(Flow.stream(() -> Next::<Integer>end), other.until(other, i -> i == 0));
            },
            /* A stream with a time, then the ways to relate it to another over the same steps */
            FlowFingerprintTest::timed,
            () -> timed().join(window(timed()), Integer::sum),
            () -> timed().join(latest(timed()), (i, _) -> i),
            () -> timed().join(soFar(timed()), (i, _) -> i),
            /* Two latest values, of a step then of the next one, or the other way round */
            () -> {
                var other = timed();
                return timed().join(latest(other), (i, _) -> i).join(latest(other.pipe(i -> i)), (i, _) -> i);
            },
            () -> {
                var other = timed();
                return timed().join(latest(other.pipe(i -> i)), (i, _) -> i).join(latest(other), (i, _) -> i);
            },
            /* The same, without a wait: only what each join reads tells them apart */
            () -> {
                var other = timed();
                return timed().join(soFar(other), (i, _) -> i).join(soFar(other.join(soFar(timed()), (i, _) -> i)), (i, _) -> i);
            },
            () -> {
                var other = timed();
                return timed().join(soFar(other.join(soFar(timed()), (i, _) -> i)), (i, _) -> i).join(soFar(other), (i, _) -> i);
            },
            () -> timed().waitFor(timed()),
            () -> timed().accumulate(Window.tumbling(Duration.ofHours(1)), (_, items) -> items)
        );

        var fingerprints = shapes.stream().map(FlowFingerprintTest::fingerprint).toList();

        Assertions.assertEquals(shapes.size(), fingerprints.stream().distinct().count(), fingerprints::toString);
    }

    /* A stream joined with a single value, two accumulators, and a step that waits for one of them */
    private static Node branches()
    {
        var offset = Flow.from(() -> 1).name("offset");
        var items = Flow.stream(() -> Next::<Integer>end).name("items").join(offset, Integer::sum).name("shifted");
        var count = items.accumulate(all -> all.size()).name("count");
        items.pipe(i -> i * 2).name("doubled").accumulate(all -> all.size()).name("sizes");
        return offset.pipe(i -> i).name("next").waitFor(count);
    }

    private static Pipe<Integer, Integer> timed()
    {
        return Flow.stream(() -> Next::<Integer>end).timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO));
    }

    private static Window.KeyedLast<Integer, Integer> latest(FlowOut<Integer> other)
    {
        return new Window.KeyedLast<>(window(other), true);
    }

    private static Window.KeyedLast<Integer, Integer> soFar(FlowOut<Integer> other)
    {
        return new Window.KeyedLast<>(window(other), false);
    }

    private static Window.Keyed<Integer, Integer> window(FlowOut<Integer> other)
    {
        return Window.within(Duration.ofMinutes(1), other).on(i -> i, i -> i);
    }

    private static Node withLatest(FlowOut<Integer> stream, FlowOut<Integer> other)
    {
        return stream.join(Window.soFar(other), (i, _) -> i).accumulate();
    }

    private static CompiledFlow compile(Node node)
    {
        return Compiler.compile(List.of(node));
    }

    private static Object fingerprint(Supplier<Node> graph)
    {
        return compile(graph.get()).fingerprint();
    }

    private static Map<Integer, String> names(CompiledFlow flow)
    {
        return flow.ranks().entrySet().stream()
            .collect(Collectors.toMap(e -> e.getValue().rank(), e -> e.getKey().name().orElse("")))
        ;
    }
}
