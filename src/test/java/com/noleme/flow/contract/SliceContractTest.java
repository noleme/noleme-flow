package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.io.output.Recipient;
import com.noleme.flow.slice.Slice;
import com.noleme.flow.slice.TestPipe;
import com.noleme.flow.slice.TestSource;
import com.noleme.flow.slice.TestStreamSource;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;

class SliceContractTest
{
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testSliceOnASingleValue(Runtimes runtime) throws CompilationException, RunException
    {
        Recipient<String> f0 = Flow
            .from(new TestSource())
            .pipe(new TestPipe())
            .collect()
        ;

        var output = runtime.run(f0);

        Assertions.assertEquals("abc_def_ghi_klm", output.get(f0));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testSliceOnStreamItems(Runtimes runtime) throws CompilationException, RunException
    {
        Recipient<String> f0 = Flow
            .from(new TestStreamSource())
            .pipe(new TestPipe())
            .accumulate(Object::toString)
            .collect()
        ;

        var output = runtime.run(f0);

        Assertions.assertEquals("[abc:_ghi_klm, def:_ghi_klm, ghi:_ghi_klm, klm:_ghi_klm, nop:_ghi_klm]", output.get(f0));
    }

    /* Both inputs run once per run: one of the two outputs is interrupted, the other goes on */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testSeveralInputsAndOutputsOnSingleValues(Runtimes runtime) throws Exception
    {
        var quoted = QUOTE.apply(new Quote(Flow.from(() -> "tea"), Flow.from(SliceContractTest::prices)));

        var output = runtime.run(quoted.prices().collect("price"), quoted.unknown().collect("unknown"));

        Assertions.assertEquals(3, output.get("price", Integer.class));
        Assertions.assertFalse(output.has("unknown"));
    }

    /* Each input runs where the node given for it does: the items once per item, the prices once per run */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testSeveralInputsAndOutputsInAStream(Runtimes runtime) throws Exception
    {
        var items = Flow.from(() -> List.of("tea", "ink", "jam")).stream(IterableGenerator::new);
        var quoted = QUOTE.apply(new Quote(items, Flow.from(SliceContractTest::prices)));
        var prices = quoted.prices().accumulate().collect();
        var unknown = quoted.unknown().accumulate().collect();

        var output = runtime.run(prices, unknown);

        Assertions.assertEquals(List.of(3, 5), List.copyOf(output.get(prices)));
        Assertions.assertEquals(List.of("ink"), List.copyOf(output.get(unknown)));
    }

    /* The items once per item of the inner stream, the prices once per item of the outer one */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testSeveralInputsAndOutputsInANestedStream(Runtimes runtime) throws Exception
    {
        var shops = Flow
            .from(() -> List.of(new Shop(List.of("tea", "ink"), Map.of("tea", 1)), new Shop(List.of("ink"), Map.of("ink", 2))))
            .stream(IterableGenerator::new)
        ;
        var quoted = QUOTE.apply(new Quote(shops.pipe(Shop::items).stream(IterableGenerator::new), shops.pipe(Shop::prices)));
        Recipient<Collection<List<Integer>>> prices = quoted.prices().<List<Integer>>accumulate(List::copyOf).accumulate().collect();

        var output = runtime.run(prices);

        Assertions.assertEquals(List.of(List.of(1), List.of(2)), List.copyOf(output.get(prices)));
    }

    /* A single input chains through pipe, whatever the slice returns */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testChainingThroughASliceWithSeveralOutputs(Runtimes runtime) throws Exception
    {
        Slice<Void, FlowOut<String>> ink = Slice.of(() -> Flow.from(() -> "ink"));
        Slice<FlowOut<String>, Quoted> quote = Slice.of(item -> QUOTE.apply(new Quote(item, Flow.from(SliceContractTest::prices))));
        var unknown = Flow.from(ink).pipe(quote).unknown().collect();

        Assertions.assertEquals("ink", runtime.run(unknown).get(unknown));
    }

    /* As compilation errors do: the node, the slices it is in, and the line of the flow that applied the first of them */
    @ParameterizedTest
    @EnumSource(Runtimes.class)
    void testRunErrorsTellWhichSliceCreatedANode(Runtimes runtime)
    {
        Slice<FlowOut<String>, FlowOut<Integer>> parse = Slice.of("parse", line -> line.pipe(Integer::parseInt).name("number"));
        Slice<FlowOut<String>, FlowOut<Integer>> report = Slice.of("report", line -> line.pipe(String::strip).pipe(parse));

        var fine = Flow.from(() -> " 1 ").pipe(report);
        var broken = Flow.from(() -> " one ").pipe(report); var applied = here();
        var flow = fine.join(broken, Integer::sum).sink(_ -> {});
        var message = Assertions.assertThrows(RunException.class, () -> runtime.run(flow)).getMessage();

        Assertions.assertTrue(message.contains(" number(" + broken.getLocation().orElseThrow() + ") (in report#"), message);
        Assertions.assertTrue(message.contains(", " + applied + ") has thrown an exception (java.lang.NumberFormatException)"), message);
        Assertions.assertTrue(message.contains("/parse#"), message);
    }

    private static Map<String, Integer> prices()
    {
        return Map.of("tea", 3, "jam", 5);
    }

    /**
     * @return the line that calls this
     */
    private static String here()
    {
        return StackWalker.getInstance().walk(frames -> frames.skip(1).findFirst()).map(frame -> frame.getFileName() + ":" + frame.getLineNumber()).orElseThrow();
    }

    /** What QUOTE is applied to */
    private record Quote(FlowOut<String> items, FlowOut<Map<String, Integer>> prices) {}

    /** What QUOTE returns */
    private record Quoted(FlowOut<Integer> prices, FlowOut<String> unknown) {}

    private record Priced(String item, Optional<Integer> price) {}

    private record Shop(List<String> items, Map<String, Integer> prices) {}

    /** Two inputs, two outputs: each item is either priced or unknown */
    private static final Slice<Quote, Quoted> QUOTE = Slice.of(in -> {
        var priced = in.items().join(in.prices(), (item, prices) -> new Priced(item, Optional.ofNullable(prices.get(item))));
        return new Quoted(
            priced.interruptIf(p -> p.price().isEmpty()).pipe(p -> p.price().orElseThrow()),
            priced.interruptIf(p -> p.price().isPresent()).pipe(Priced::item)
        );
    });
}
