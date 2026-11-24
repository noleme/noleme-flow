package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowAssertion;
import com.noleme.flow.FlowDealer;
import com.noleme.flow.FlowState;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.compiler.RunException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Ported from PipelineRuntimeTest and ParallelRuntimeTest.
 */
public class RuntimeContractTest
{
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testSimpleStringEdit(Runtimes runtime) throws RunException, CompilationException
    {
        var pipeAssertion = new FlowAssertion();

        var pipe = Flow.from(() -> "This is my string.")
            .into((s) -> {
                return s.replace(" is ", " is not ");
            })
            .into((value) -> {
                Assertions.assertEquals("This is not my string.", value);
                pipeAssertion.activate();
            });

        runtime.run(pipe);

        Assertions.assertTrue(pipeAssertion.isActivated());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testSimpleArithmetic1(Runtimes runtime) throws RunException, CompilationException
    {
        var pipeAssertion = new FlowAssertion();

        var pipe = FlowDealer.sourceReturns8().into((value) -> {
            Assertions.assertEquals(8, value);
            pipeAssertion.activate();
        });

        runtime.run(pipe);

        Assertions.assertTrue(pipeAssertion.isActivated());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testSimpleArithmetic2(Runtimes runtime) throws RunException, CompilationException
    {
        var pipeAssertion = new FlowAssertion();

        var pipe = FlowDealer.sourceReturns9().into((value) -> {
            Assertions.assertEquals(9, value);
            pipeAssertion.activate();
        });

        runtime.run(pipe);

        Assertions.assertTrue(pipeAssertion.isActivated());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testSimpleArithmetic3(Runtimes runtime) throws RunException, CompilationException
    {
        var pipeAssertion = new FlowAssertion();

        var pipe = FlowDealer.sourceReturns6().into((value) -> {
            Assertions.assertEquals(6, value);
            pipeAssertion.activate();
        });

        runtime.run(pipe);
        Assertions.assertTrue(pipeAssertion.isActivated());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testSimpleArithmetic4(Runtimes runtime) throws RunException, CompilationException
    {
        var pipeAssertion1 = new FlowAssertion();
        var pipeAssertion2 = new FlowAssertion();

        var pipe = FlowDealer.sourceReturns6();

        var sink1 = pipe.into((value) -> {
            Assertions.assertEquals(6, value);
            pipeAssertion1.activate();
        });
        var sink2 = pipe
            .into((value) -> value * 3)
            .into((value) -> {
                Assertions.assertEquals(18, value);
                pipeAssertion2.activate();
            });

        runtime.run(sink1, sink2);

        Assertions.assertTrue(pipeAssertion1.isActivated());
        Assertions.assertTrue(pipeAssertion2.isActivated());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testSimpleArithmetic5(Runtimes runtime) throws RunException, CompilationException
    {
        var pipeAssertion1 = new FlowAssertion();
        var pipeAssertion2 = new FlowAssertion();

        var pipe = FlowDealer.sourceReturns6();

        var sink1 = pipe.into((value) -> {
            Assertions.assertEquals(6, value);
            Assertions.assertTrue(pipeAssertion1.isActivated());
            pipeAssertion2.activate();
        });
        var sink2 = pipe
            .into((value) -> value * 3)
            .into((value) -> {
                Assertions.assertEquals(18, value);
                pipeAssertion1.activate();
            });

        sink1.after(sink2);

        runtime.run(sink1, sink2);

        Assertions.assertTrue(pipeAssertion2.isActivated());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testSimpleJoin1(Runtimes runtime) throws RunException, CompilationException
    {
        var pipeAssertion = new FlowAssertion();

        var pipe = FlowDealer.joinSub(
            FlowDealer.sourceReturns8(),
            FlowDealer.sourceReturns9()
        ).into((value) -> {
            Assertions.assertEquals(-1, value);
            pipeAssertion.activate();
        });

        runtime.run(pipe);

        Assertions.assertTrue(pipeAssertion.isActivated());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testSimpleJoin2(Runtimes runtime) throws RunException, CompilationException
    {
        var pipeAssertion = new FlowAssertion();

        var pipe = FlowDealer.joinSub(
            FlowDealer.joinMult(
                FlowDealer.sourceReturns8(),
                FlowDealer.sourceReturns9()
            ),
            FlowDealer.sourceReturns6()
        ).into((value) -> {
            Assertions.assertEquals(66, value);
            pipeAssertion.activate();
        });

        runtime.run(pipe);

        Assertions.assertTrue(pipeAssertion.isActivated());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testDrift1(Runtimes runtime) throws RunException, CompilationException
    {
        FlowState<Integer> stateA = new FlowState<>();
        FlowState<Integer> stateB = new FlowState<>();
        FlowState<Integer> stateC = new FlowState<>();

        var flow = Flow.from(() -> 10)
            .into(i -> i * 2)
            .driftSink(stateA::setValue)
            .into(i -> i / 4)
            .driftSink(stateB::setValue)
            .into(i -> i * 2)
            .into(stateC::setValue);

        runtime.run(flow);

        Assertions.assertEquals(20, stateA.getValue());
        Assertions.assertEquals(5, stateB.getValue());
        Assertions.assertEquals(10, stateC.getValue());
    }
}
