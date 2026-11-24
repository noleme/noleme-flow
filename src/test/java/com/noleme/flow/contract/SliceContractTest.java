package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.io.output.Recipient;
import com.noleme.flow.slice.TestPipe;
import com.noleme.flow.slice.TestSource;
import com.noleme.flow.slice.TestStreamSource;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Ported from PipelineSliceTest.
 */
public class SliceContractTest
{
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testTypedFlow_asLead(Runtimes runtime) throws CompilationException, RunException
    {
        Recipient<String> f0 = Flow
            .from(new TestSource())
            .pipe(new TestPipe()).asFlow()
            .collect()
        ;

        var output = runtime.run(f0);

        Assertions.assertEquals("abc_def_ghi_klm", output.get(f0));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testTypedFlow_asStream(Runtimes runtime) throws CompilationException, RunException
    {
        Recipient<String> f0 = Flow
            .from(new TestStreamSource())
            .pipe(new TestPipe()).asStream()
            .accumulate(Object::toString)
            .collect()
        ;

        var output = runtime.run(f0);

        Assertions.assertEquals("[abc:_ghi_klm, def:_ghi_klm, ghi:_ghi_klm, klm:_ghi_klm, nop:_ghi_klm]", output.get(f0));
    }
}
