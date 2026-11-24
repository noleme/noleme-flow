package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowDealer;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.compiler.RunException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Ported from PipelineCollectTest and ParallelCollectTest.
 */
public class CollectContractTest
{
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testCollect1(Runtimes runtime) throws RunException, CompilationException
    {
        var flow = FlowDealer.joinSub(
            FlowDealer.joinMult(
                FlowDealer.sourceReturns8(),
                FlowDealer.sourceReturns9()
            ),
            FlowDealer.sourceReturns6()
        ).collect();

        var output = runtime.compiler().compile(flow).run();

        Assertions.assertEquals(66, output.get(flow));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testCollect2(Runtimes runtime) throws RunException, CompilationException
    {
        var flow = FlowDealer.sourceReturns8()
            .into(i -> i * 3)
            .join(FlowDealer.sourceReturns9(), (a, b) -> a - b)
            .join(FlowDealer.sourceReturns6(), (a, b) -> a ^ b)
            .join(FlowDealer.sourceReturns8(), (a, b) -> ((float)a / (float)b))
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(1.125F, output.get(flow));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testCollect2Variant(Runtimes runtime) throws RunException, CompilationException
    {
        var flow = FlowDealer.sourceReturns8()
            .into(i -> i * 3)
            .join(FlowDealer.sourceReturns9(), (a, b) -> a - b)
            .join(FlowDealer.sourceReturns6(), (a, b) -> a ^ b)
            .join(FlowDealer.sourceReturns8(), (a, b) -> ((float)a / (float)b))
            .collect()
        ;

        var output = runtime.compiler().compile(flow).run();
        Assertions.assertEquals(1.125F, output.get(flow));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testSample1(Runtimes runtime) throws RunException, CompilationException
    {
        var flow = FlowDealer.sourceReturns8()
            .into(i -> i * 3)
            .join(FlowDealer.sourceReturns9(), (a, b) -> a - b)
            .sample("a")
            .join(FlowDealer.sourceReturns6(), (a, b) -> a ^ b)
            .sample("b")
            .join(FlowDealer.sourceReturns8(), (a, b) -> ((float)a / (float)b))
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(15, output.get("a", Integer.class));
        Assertions.assertEquals(9, output.get("b", Integer.class));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testSampleError1(Runtimes runtime) throws RunException, CompilationException
    {
        var flow = FlowDealer.sourceReturns8()
            .into(i -> i * 3)
            .join(FlowDealer.sourceReturns9(), (a, b) -> a - b)
            .sample("a")
            .join(FlowDealer.sourceReturns6(), (a, b) -> a ^ b)
        ;

        var output = runtime.run(flow);

        Assertions.assertThrows(ClassCastException.class, () -> output.get("a", Double.class));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testSampleError1Variant(Runtimes runtime) throws RunException, CompilationException
    {
        var flow = FlowDealer.sourceReturns8()
            .into(i -> i * 3)
            .join(FlowDealer.sourceReturns9(), (a, b) -> a - b)
            .sample("a")
            .join(FlowDealer.sourceReturns6(), (a, b) -> a ^ b)
        ;

        var output = runtime.run(flow);

        Assertions.assertThrows(ClassCastException.class, () -> output.get("a", String.class));
    }
}
