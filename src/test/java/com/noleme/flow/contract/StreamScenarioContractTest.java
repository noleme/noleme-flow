package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowAssertion;
import com.noleme.flow.actor.accumulator.AccumulationException;
import com.noleme.flow.actor.generator.IntegerGenerator;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.Collection;
import java.util.List;

/**
 * Ported from PipelineStreamTest and ParallelStreamTest.
 */
public class StreamScenarioContractTest
{
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStream(Runtimes runtime) throws RunException, CompilationException
    {
        var assertion = new FlowAssertion();

        var flow = Flow
            .from(() -> List.of(1, 2, 3, 4, 5))
            .stream(IterableGenerator::new)
            .into(i -> i + 1)
            .sink(i -> assertion.activate())
        ;

        runtime.run(flow);

        Assertions.assertTrue(assertion.isActivated());
        Assertions.assertEquals(5, assertion.getActivationCount());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testSingleItemStream(Runtimes runtime) throws RunException, CompilationException
    {
        var assertion = new FlowAssertion();

        var flow = Flow
            .from(() -> List.of(1))
            .stream(IterableGenerator::new)
            .into(i -> i + 1)
            .sink(i -> {
                Assertions.assertEquals(2, i);
                assertion.activate();
            })
        ;

        runtime.run(flow);

        Assertions.assertTrue(assertion.isActivated());
        Assertions.assertEquals(1, assertion.getActivationCount());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAccumulation(Runtimes runtime) throws RunException, CompilationException
    {
        var assertion = new FlowAssertion();

        var flow = Flow
            .from(() -> List.of(1, 2, 3, 4, 5))
            .stream(IterableGenerator::new)
            .into(i -> i + 1)
            .accumulate(ls -> ls.stream()
                .reduce(Integer::sum)
                .orElseThrow(() -> new AccumulationException("Could not sum stream data."))
            )
            .driftSink(i -> assertion.activate())
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(20, output.get(flow));
        Assertions.assertTrue(assertion.isActivated());
        Assertions.assertEquals(1, assertion.getActivationCount());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamJoinSmall(Runtimes runtime) throws RunException, CompilationException
    {
        var flowA = Flow
            .from(() -> 3).name("source_a")
            .into(i -> i + 2).name("flow_a")
        ;

        var flow = Flow
            .from(() -> List.of(1, 2, 3, 4, 5)).name("source_b")
            .stream(IterableGenerator::new)
            .into(i -> i + 1).name("flow_b")
            .join(flowA, (current, a) -> current * a)
            .accumulate(ls -> ls.stream()
                .reduce(Integer::sum)
                .orElseThrow(() -> new AccumulationException("Could not sum stream data."))
            )
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(100, output.get(flow));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamJoinSmallVariant(Runtimes runtime) throws RunException, CompilationException
    {
        var flowA = Flow
            .from(() -> 3)
            .into(i -> i + 2)
        ;

        var flow = Flow
            .from(() -> List.of(1, 2, 3, 4, 5))
            .stream(IterableGenerator::new)
            .into(i -> i + 1)
            .join(flowA, (current, a) -> current * a)
            .accumulate(ls -> ls.stream()
                .reduce(Integer::sum)
                .orElseThrow(() -> new AccumulationException("Could not sum stream data."))
            )
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(100, output.get(flow));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamJoinLarge(Runtimes runtime) throws RunException, CompilationException
    {
        var flowA = Flow
            .from(() -> 3)
            .into(i -> i + 2)
        ;

        var flowB = Flow
            .from(() -> 2)
            .into(i -> i * 3)
        ;

        var flow = Flow
            .from(() -> List.of(1, 2, 3, 4, 5))
            .stream(IterableGenerator::new)
            .into(i -> i + 1)
            .join(flowA, (current, a) -> current * a)
            .into(i -> i - 1)
            .accumulate(ls -> ls.stream()
                .reduce(Integer::sum)
                .orElseThrow(() -> new AccumulationException("Could not sum stream data."))
            )
            .join(flowB, (current, b) -> current * b)
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(570, output.get(flow));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamGenerator(Runtimes runtime) throws RunException, CompilationException
    {
        /* We generate integers starting from 1 and multiplying the output by 3 until we reach 100M */
        var flow = Flow
            .stream(() -> new IntegerGenerator(1, 100_000_000, i -> i * 3))
            .into(i -> i + 1)
            .accumulate(Collection::size)
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(17, output.get(flow));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamGeneratorWithJoin(Runtimes runtime) throws RunException, CompilationException
    {
        var flowA = Flow
            .stream(() -> new IntegerGenerator(1, 500_000_000, i -> i * 3))
            .into(i -> i + 1)
            .accumulate(Collection::size)
        ;

        var flowB = Flow
            .stream(() -> new IntegerGenerator(1, 500_000_000, i -> i * 2))
            .into(i -> i + 2)
            .accumulate(Collection::size)
        ;

        var flow = flowA.join(flowB, Integer::sum)
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(48, output.get(flow));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamGeneratorWithJoinVariant(Runtimes runtime) throws RunException, CompilationException
    {
        var flowA = Flow
            .stream(() -> new IntegerGenerator(1, 500_000_000, i -> i * 3))
            .into(i -> i + 1)
            .accumulate(Collection::size)
        ;

        var flowB = Flow
            .stream(() -> new IntegerGenerator(1, 500_000_000, i -> i * 2)).setMaxParallelism(2)
            .into(i -> i + 2)
            .accumulate(Collection::size)
        ;

        var flow = flowA.join(flowB, Integer::sum)
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(48, output.get(flow));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamAfterFlow(Runtimes runtime) throws RunException, CompilationException
    {
        var assertion = new FlowAssertion();

        var flowA = Flow
            .from(() -> 3)
            .into(i -> i * 4)
            .driftSink(i -> assertion.activate())
        ;

        var flowB = Flow
            .from(() -> List.of(6, 7, 8, 9))
            .stream(IterableGenerator::new)
            .into(i -> i + 2)
            .driftSink(i -> assertion.activate())
            .accumulate(Collection::size)
            .collect()
        ;

        Flow.sources(flowB).forEach(s -> s.after(flowA));

        var output = runtime.run(flowB);

        Assertions.assertEquals(4, output.get(flowB));
        Assertions.assertTrue(assertion.isActivated());
        Assertions.assertEquals(5, assertion.getActivationCount());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamAfterFlowVariant(Runtimes runtime) throws RunException, CompilationException
    {
        var assertion = new FlowAssertion();

        var flowA = Flow
            .from(() -> 3)
            .into(i -> i * 4)
            .driftSink(i -> assertion.activate())
        ;

        var flowB = Flow
            .from(() -> List.of(6, 7, 8, 9))
            .stream(IterableGenerator::new)
            .into(i -> i + 2)
            .driftSink(i -> assertion.activate())
            .accumulate(Collection::size)
            .collect()
        ;

        Flow.sources(flowB).forEach(s -> s.after(flowA));

        var output = runtime.run(flowA, flowB);

        Assertions.assertEquals(4, output.get(flowB));
        Assertions.assertTrue(assertion.isActivated());
        Assertions.assertEquals(5, assertion.getActivationCount());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStreamAfterStream(Runtimes runtime) throws RunException, CompilationException
    {
        var assertion = new FlowAssertion();

        var flowA = Flow
            .from(() -> List.of(1, 2, 3, 4, 5))
            .stream(IterableGenerator::new)
            .into(i -> i + 1)
            .driftSink(i -> assertion.activate())
            .accumulate(ls -> ls.stream()
                .reduce(Integer::sum)
                .orElseThrow(() -> new AccumulationException("Could not sum stream data."))
            )
        ;

        var flowB = Flow
            .from(() -> List.of(6, 7, 8, 9))
            .stream(IterableGenerator::new)
            .into(i -> i + 2)
            .driftSink(i -> assertion.activate())
            .accumulate(ls -> ls.stream()
                .reduce(Integer::sum)
                .orElseThrow(() -> new AccumulationException("Could not sum stream data."))
            )
        ;

        var flow = flowA
            .join(flowB, Integer::sum)
            .collect()
        ;

        Flow.sources(flowB).forEach(s -> s.after(flowA));

        var output = runtime.run(flow);
        
        Assertions.assertEquals(58, output.get(flow));
        Assertions.assertTrue(assertion.isActivated());
        Assertions.assertEquals(9, assertion.getActivationCount());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testGeneratorFeedingAnAccumulatorDirectly(Runtimes runtime) throws RunException, CompilationException
    {
        var flow = Flow
            .from(() -> List.of(1, 2, 3, 4, 5))
            .stream(IterableGenerator::new)
            .accumulate(ls -> ls.stream()
                .reduce(Integer::sum)
                .orElseThrow(() -> new AccumulationException("Could not sum stream data."))
            )
            .collect()
        ;

        var output = runtime.run(flow);

        Assertions.assertEquals(15, output.get(flow));
    }
}
