package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowAssertion;
import com.noleme.flow.actor.accumulator.AccumulationException;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.io.input.Input;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;

/**
 * Ported from PipelineInputTest and ParallelInputTest.
 */
public class InputContractTest
{
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testInputInteger(Runtimes runtime) throws RunException, CompilationException
    {
        var assertion = new FlowAssertion();

        var flow = Flow
            .<Integer>from("my_input")
            .pipe(i -> i + 2)
            .sink(i -> {
                assertion.activate();
                Assertions.assertEquals(5, i);
            })
        ;

        runtime.run(Input.of("my_input", 3), flow);

        Assertions.assertTrue(assertion.isActivated());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testInputIntegerTyped(Runtimes runtime) throws RunException, CompilationException
    {
        var assertion = new FlowAssertion();

        var input = Input.key(Integer.class);
        var flow = Flow
            .from(input)
            .pipe(i -> i + 2)
            .sink(i -> {
                assertion.activate();
                Assertions.assertEquals(5, i);
            })
        ;

        runtime.run(Input.of(input, 3), flow);

        Assertions.assertTrue(assertion.isActivated());
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testInputArray(Runtimes runtime) throws RunException, CompilationException
    {
        var flow = Flow
            .<Integer[]>from("my_input")
            .pipe(a -> a.length)
            .collect()
        ;

        var output = runtime.run(Input.of("my_input", new Integer[]{1, 3, 4}), flow);
        Assertions.assertEquals(3, output.get(flow));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testInputGeneric(Runtimes runtime) throws RunException, CompilationException
    {
        var flow = Flow
            .<List<Integer>>from("my_input")
            .pipe(List::size)
            .collect()
        ;

        var output = runtime.run(Input.of("my_input", List.of(234, 244)), flow);
        Assertions.assertEquals(2, output.get(flow));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testInputRepeat(Runtimes runtime) throws RunException, CompilationException
    {
        var flow = Flow
            .<List<Integer>>from("my_input")
            .pipe(List::size)
            .collect()
        ;

        var compiled = runtime.compiler().compile(flow);

        var output1 = compiled.run(Input.of("my_input", List.of(234, 244)));
        Assertions.assertEquals(2, output1.get(flow));

        var output2 = compiled.run(Input.of("my_input", List.of(234, 94, 12, 2, 244)));
        Assertions.assertEquals(5, output2.get(flow));

        var output3 = compiled.run(Input.of("my_input", List.of(234, 244, 2)));
        Assertions.assertEquals(3, output3.get(flow));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testInputStreamRepeat(Runtimes runtime) throws RunException, CompilationException
    {
        var flow = Flow
            .<List<Integer>>from("my_input")
            .stream(IterableGenerator::new)
            .pipe(i -> i + 2)
            .accumulate(vals -> vals.stream().reduce(Integer::sum).orElseThrow(() -> new AccumulationException("Could not sum values.")))
            .collect()
        ;

        var compiled = runtime.compiler().compile(flow);

        var output1 = compiled.run(Input.of("my_input", List.of(234, 244)));
        Assertions.assertEquals(482, output1.get(flow));

        var output2 = compiled.run(Input.of("my_input", List.of(234, 94, 12, 2, 244)));
        Assertions.assertEquals(596, output2.get(flow));

        var output3 = compiled.run(Input.of("my_input", List.of(234, 244, 2)));
        Assertions.assertEquals(486, output3.get(flow));
    }
}
