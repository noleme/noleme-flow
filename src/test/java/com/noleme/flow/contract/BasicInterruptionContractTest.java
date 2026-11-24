package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowDealer;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.compiler.RunException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Ported from PipelineInterruptionTest and ParallelInterruptionTest.
 */
public class BasicInterruptionContractTest
{
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testInterruptAlways(Runtimes runtime) throws RunException, CompilationException
    {
        var flow = FlowDealer.sourceReturns8()
            .into(i -> i * 3)
            .join(FlowDealer.sourceReturns9(), (a, b) -> a - b)
            .sample("before_interruption")
            .interrupt()
            .into(i -> i * 3)
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(15, output.get("before_interruption", Integer.class));
        Assertions.assertNull(output.get(flow));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testInterruptNotPassing(Runtimes runtime) throws RunException, CompilationException
    {
        var flow = FlowDealer.sourceReturns8()
            .into(i -> i * 3)
            .join(FlowDealer.sourceReturns9(), (a, b) -> a - b)
            .interruptIf(i -> i != 15)
            .into(i -> i * 3)
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(45, output.get(flow));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testInterruptPassing(Runtimes runtime) throws RunException, CompilationException
    {
        var flow = FlowDealer.sourceReturns8()
            .into(i -> i * 3)
            .join(FlowDealer.sourceReturns9(), (a, b) -> a - b)
            .interruptIf(i -> i == 15)
            .into(i -> i * 3)
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertNull(output.get(flow));
    }
}
