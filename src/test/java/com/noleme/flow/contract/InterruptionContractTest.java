package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * An interruption blocks the downstream branch of the node it happens at, and the rest of the flow goes on.
 */
class InterruptionContractTest
{
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testSourceInterruption(Runtimes runtime) throws Exception
    {
        Assertions.assertEquals(Optional.empty(), result(runtime, Flow.from(() -> 1).interrupt()));
        Assertions.assertEquals(Optional.empty(), result(runtime, Flow.from(() -> 1).interruptIf(i -> i == 1)));
        Assertions.assertEquals(Optional.of(1), result(runtime, Flow.from(() -> 1).interruptIf(i -> i == 2)));
    }

    /* A condition may read something, and fail as any actor does: that isn't an interruption */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAConditionThatFails(Runtimes runtime)
    {
        var flow = Flow.from(() -> 1).interruptIf(_ -> { throw new IOException("unreachable"); });

        var error = Assertions.assertThrows(RunException.class, () -> runtime.run(flow));

        Assertions.assertInstanceOf(IOException.class, error.getCause());
        Assertions.assertEquals("unreachable", error.getCause().getMessage());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testPipeInterruption(Runtimes runtime) throws Exception
    {
        Assertions.assertEquals(Optional.empty(), result(runtime, Flow.from(() -> 1).pipe(i -> i + 1).interrupt()));
        Assertions.assertEquals(Optional.empty(), result(runtime, Flow.from(() -> 1).pipe(i -> i + 1).interruptIf(i -> i == 2)));
        Assertions.assertEquals(Optional.of(2), result(runtime, Flow.from(() -> 1).pipe(i -> i + 1).interruptIf(i -> i == 1)));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testJoinInterruption(Runtimes runtime) throws Exception
    {
        Assertions.assertEquals(Optional.empty(), result(runtime, Flow.from(() -> 1).join(Flow.from(() -> 2), Integer::sum).interrupt()));
        Assertions.assertEquals(Optional.empty(), result(runtime, Flow.from(() -> 1).join(Flow.from(() -> 2), Integer::sum).interruptIf(i -> i == 3)));
        Assertions.assertEquals(Optional.of(3), result(runtime, Flow.from(() -> 1).join(Flow.from(() -> 2), Integer::sum).interruptIf(i -> i == 1)));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamGeneratorInterruption(Runtimes runtime) throws Exception
    {
        Assertions.assertEquals(List.of(), streamed(runtime, Flow.from(() -> List.of(1, 2, 3)).stream(IterableGenerator::new).interrupt()));
        Assertions.assertEquals(List.of(1, 3), streamed(runtime, Flow.from(() -> List.of(1, 2, 3)).stream(IterableGenerator::new).interruptIf(i -> i == 2)));
        Assertions.assertEquals(List.of(1, 2, 3), streamed(runtime, Flow.from(() -> List.of(1, 2, 3)).stream(IterableGenerator::new).interruptIf(i -> i > 3)));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamPipeInterruption(Runtimes runtime) throws Exception
    {
        Assertions.assertEquals(List.of(), streamed(runtime, Flow.from(() -> List.of(1, 2, 3)).stream(IterableGenerator::new).pipe(i -> i * 10).interrupt()));
        Assertions.assertEquals(List.of(10, 30), streamed(runtime, Flow.from(() -> List.of(1, 2, 3)).stream(IterableGenerator::new).pipe(i -> i * 10).interruptIf(i -> i == 20)));
        Assertions.assertEquals(List.of(10, 20, 30), streamed(runtime, Flow.from(() -> List.of(1, 2, 3)).stream(IterableGenerator::new).pipe(i -> i * 10).interruptIf(i -> i > 30)));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamJoinInterruption(Runtimes runtime) throws Exception
    {
        Assertions.assertEquals(List.of(), streamed(runtime, Flow.from(() -> List.of(1, 2, 3)).stream(IterableGenerator::new).join(Flow.from(() -> 10), Integer::sum).interrupt()));
        Assertions.assertEquals(List.of(11, 13), streamed(runtime, Flow.from(() -> List.of(1, 2, 3)).stream(IterableGenerator::new).join(Flow.from(() -> 10), Integer::sum).interruptIf(i -> i == 12)));
        Assertions.assertEquals(List.of(11, 12, 13), streamed(runtime, Flow.from(() -> List.of(1, 2, 3)).stream(IterableGenerator::new).join(Flow.from(() -> 10), Integer::sum).interruptIf(i -> i > 13)));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testInterruptionDoesNotBlockAnIndependentBranch(Runtimes runtime) throws Exception
    {
        var interrupted = Flow.from(() -> 1).interrupt().pipe(i -> i + 1).collect();
        var independent = Flow.from(() -> 2).pipe(i -> i + 1).collect();

        var output = runtime.run(interrupted, independent);

        Assertions.assertFalse(output.has(interrupted));
        Assertions.assertEquals(3, output.get(independent));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testJoinWithAnInterruptedSideIsBlocked(Runtimes runtime) throws Exception
    {
        var other = Flow.from(() -> 2);
        var otherResult = other.pipe(i -> i * 10).collect();
        var joined = Flow.from(() -> 1).interrupt().join(other, Integer::sum).collect();

        var output = runtime.run(joined, otherResult);

        Assertions.assertFalse(output.has(joined));
        Assertions.assertEquals(20, output.get(otherResult));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testJoinWithBothSidesInterruptedIsBlocked(Runtimes runtime) throws Exception
    {
        var joined = Flow.from(() -> 1).interrupt().join(Flow.from(() -> 2).interrupt(), Integer::sum).collect();
        var independent = Flow.from(() -> 3).collect();

        var output = runtime.run(joined, independent);

        Assertions.assertFalse(output.has(joined));
        Assertions.assertEquals(3, output.get(independent));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testDiamondBelowAnInterruptedSourceIsBlocked(Runtimes runtime) throws Exception
    {
        var source = Flow.from(() -> 1).interrupt();
        var diamond = source.pipe(i -> i + 1).join(source.pipe(i -> i * 2), Integer::sum).collect();
        var independent = Flow.from(() -> 3).collect();

        var output = runtime.run(diamond, independent);

        Assertions.assertFalse(output.has(diamond));
        Assertions.assertEquals(3, output.get(independent));
    }

    /* Like a join: a step that waits for an interrupted step, or for a step an interruption blocked, is blocked */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWaitingForAnInterruptedOrBlockedStepIsBlocked(Runtimes runtime) throws Exception
    {
        var interrupted = Flow.from(() -> 1).interrupt();
        var blocked = interrupted.pipe(i -> i + 1);
        var afterInterrupted = new AtomicBoolean();
        var afterBlocked = new AtomicBoolean();
        var first = Flow.from(() -> 2).waitFor(interrupted).sink(i -> afterInterrupted.set(true));
        var second = Flow.from(() -> 3).waitFor(blocked).sink(i -> afterBlocked.set(true));
        var independent = Flow.from(() -> 4).collect();

        var output = runtime.run(blocked, first, second, independent);

        Assertions.assertFalse(afterInterrupted.get(), "a step waiting for an interrupted step ran");
        Assertions.assertFalse(afterBlocked.get(), "a step waiting for a blocked step ran");
        Assertions.assertEquals(4, output.get(independent));
    }

    private static <T> Optional<T> result(Runtimes runtime, FlowOut<T> node) throws Exception
    {
        var recipient = node.collect();
        var output = runtime.run(recipient);
        return output.has(recipient) ? Optional.of(output.get(recipient)) : Optional.empty();
    }

    private static List<Integer> streamed(Runtimes runtime, FlowOut<Integer> node) throws Exception
    {
        var recipient = node.accumulate(items -> {
            var list = new ArrayList<>(items);
            list.sort(null);
            return list;
        }).collect();
        return runtime.run(recipient).get(recipient);
    }
}
