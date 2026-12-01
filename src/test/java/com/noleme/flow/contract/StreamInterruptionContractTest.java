package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowAssertion;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.Collection;
import java.util.List;

/**
 * Ported from PipelineStreamInterruptionTest and ParallelStreamInterruptionTest.
 */
class StreamInterruptionContractTest
{
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamInterruptAlways(Runtimes runtime) throws RunException, CompilationException
    {
        var assertion = new FlowAssertion();

        var flow = Flow
            .from(() -> List.of(1, 2, 3, 4, 5))
            .stream(IterableGenerator::new)
            .pipe(i -> i + 1)
            .interrupt()
            .sink(i -> assertion.activate())
        ;

        runtime.run(flow);
        Assertions.assertFalse(assertion.isActivated());
        Assertions.assertEquals(0, assertion.getActivationCount());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamInterruptIf(Runtimes runtime) throws RunException, CompilationException
    {
        var assertion = new FlowAssertion();

        var flow = Flow
            .from(() -> List.of(1, 2, 3, 4, 5))
            .stream(IterableGenerator::new)
            .pipe(i -> i + 1)
            .interruptIf(i -> i <= 3)
            .sink(i -> assertion.activate())
        ;

        runtime.run(flow);
        Assertions.assertTrue(assertion.isActivated());
        Assertions.assertEquals(3, assertion.getActivationCount());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamInterruptIfAccumulate(Runtimes runtime) throws RunException, CompilationException
    {
        var flow = Flow
            .from(() -> List.of(1, 2, 3, 4, 5))
            .stream(IterableGenerator::new)
            .pipe(i -> i + 1)
            .interruptIf(i -> i <= 3)
            .accumulate(Collection::size)
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(3, output.get(flow));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamInterruptIfAccumulateVariant(Runtimes runtime) throws RunException, CompilationException
    {
        var flow = Flow
            .from(() -> List.of(1, 2, 3, 4, 5))
            .stream(IterableGenerator::new)
            .interruptIf(i -> i < 3)
            .pipe(i -> i + 1)
            .accumulate(Collection::size)
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(3, output.get(flow));
    }

    /* A stream step read by an accumulator and by a join that gets blocked: its items are kept for the accumulator only */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAccumulatedStepWithABlockedConsumer(Runtimes runtime) throws RunException, CompilationException
    {
        var lost = Flow.from(() -> 1).interruptIf(i -> true);
        var doubled = Flow.from(() -> List.of(1, 2, 3)).stream(IterableGenerator::new).pipe(i -> i * 2);
        var all = doubled.accumulate(List::copyOf).collect();
        var joined = doubled.join(lost, Integer::sum).accumulate(Collection::size).collect();

        var output = runtime.run(all, joined);

        Assertions.assertEquals(List.of(2, 4, 6), output.get(all));
        Assertions.assertEquals(0, output.get(joined));
    }
}
