package com.noleme.flow;

import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.actor.generator.IntegerGenerator;
import com.noleme.flow.io.input.Input;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;

/**
 * @author Pierre LECERF (pierre@noleme.com)
 * Created on 09/11/2022
 */
public class FlowTest
{
    /* It would be about another step than it looks, or about none */
    @Test
    void testNonFatalIsSaidRightAfterItsStep()
    {
        var pipe = Flow.from(() -> 1).pipe(i -> i + 1);

        Assertions.assertTrue(refusal(() -> pipe.driftSink(_ -> {}).nonFatal()).contains("Pipe(FlowTest.java:"));
        refusal(() -> Flow.from(() -> 1).driftSink(_ -> {}).nonFatal());
        refusal(() -> pipe.join(pipe, Integer::sum).sample("sum").nonFatal());
        refusal(() -> pipe.waitFor(pipe).nonFatal());
        refusal(() -> pipe.waitFor(Window.before(Duration.ZERO, pipe)).nonFatal());
        refusal(() -> pipe.or(pipe).nonFatal());
        refusal(() -> pipe.collect().nonFatal());
        refusal(() -> pipe.pipe(i -> i).nonFatal(_ -> {}).nonFatal());
        Assertions.assertThrows(NullPointerException.class, () -> pipe.pipe(i -> i).nonFatal(null));
        Assertions.assertDoesNotThrow(() -> pipe.pipe(i -> i).nonFatal().name("named").pipe(Integer::toUnsignedString).nonFatal());
    }

    @Test
    void testWithIsSaidRightAfterItsStep()
    {
        Wrapper wrapper = Callable::call;
        var pipe = Flow.from(() -> 1).pipe(i -> i + 1);

        Assertions.assertTrue(refusal(() -> pipe.driftSink(_ -> {}).with(wrapper)).contains("Pipe(FlowTest.java:"));
        refusal(() -> Flow.from(() -> 1).driftSink(_ -> {}).with(wrapper));
        refusal(() -> Flow.from(Input.key(Integer.class)).with(wrapper));
        refusal(() -> pipe.waitFor(pipe).with(wrapper));
        refusal(() -> pipe.timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO)).with(wrapper));
        refusal(() -> pipe.or(pipe).with(wrapper));
        refusal(() -> pipe.collect().with(wrapper));
        Assertions.assertThrows(NullPointerException.class, () -> pipe.pipe(i -> i).with(null));
        Assertions.assertThrows(NullPointerException.class, () -> wrapper.andThen(null));
        Assertions.assertDoesNotThrow(() -> pipe.pipe(i -> i).with(wrapper).nonFatal().with(wrapper).name("named").pipe(i -> i).with(wrapper));
    }

    private static String refusal(Executable said)
    {
        return Assertions.assertThrows(IllegalStateException.class, said).getMessage();
    }

    @Test
    public void testAdapter_pipe()
    {
        var flow = Flow.from(() -> List.of(1, 2, 3))
            .pipe(Flow.aggregate(i -> i + 1))
            .pipe(l -> l.stream().reduce(Integer::sum).orElseThrow())
            .collect()
        ;

        var output = Assertions.assertDoesNotThrow(() -> Flow.createPipeline(flow).run());
        Assertions.assertEquals(9, output.get(flow));
    }

    @Test
    void nodeLists_areReadOnly()
    {
        var source = Flow.from(() -> 1);
        var pipe = source.pipe(i -> i + 1);
        var join = source.join(pipe, Integer::sum);
        var sink = join.waitFor(pipe).sink(i -> {});

        Assertions.assertEquals(List.of(pipe, join), source.getDownstream());
        Assertions.assertEquals(List.of(pipe, join), source.getRequiredBy());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> source.getDownstream().add(sink));
        Assertions.assertThrows(UnsupportedOperationException.class, () -> source.getRequiredBy().clear());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> pipe.getRequirements().clear());
    }

    /* Neither side of a relation waits for the other: it is no requirement, and both know about it */
    @Test
    void testRelatedStreamsDontRequireEachOther()
    {
        var control = Flow.stream(() -> Next::<Integer>end);
        var stream = Flow.stream(() -> Next::<Integer>end).until(control, i -> i == 0);
        var joined = stream.join(Window.soFar(control), (i, latest) -> i + latest.orElse(0));
        var plain = stream.join(stream, Integer::sum);

        var signal = stream.getSignals().getFirst();
        Assertions.assertEquals(List.of(signal), stream.getRelated());
        Assertions.assertEquals(List.of(stream), signal.getRelated());
        Assertions.assertEquals(List.of(), stream.getRequirements());

        Assertions.assertEquals(Optional.of(Window.soFar(control)), joined.getLookup());
        Assertions.assertEquals(Optional.empty(), plain.getLookup());
        Assertions.assertEquals(List.of(stream), joined.getRequirements());
        Assertions.assertEquals(List.of(stream, control), joined.getUpstream());
        Assertions.assertEquals(List.of(control), joined.getRelated());
        Assertions.assertEquals(List.of(joined), control.getRelated());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> control.getRelated().clear());
    }
}
