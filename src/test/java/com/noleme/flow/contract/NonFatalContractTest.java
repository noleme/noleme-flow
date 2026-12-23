package com.noleme.flow.contract;

import com.noleme.flow.DeadLetter;
import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.actor.extractor.ExtractionException;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.input.Key;
import com.noleme.flow.node.Node;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.IntStream;

import static com.noleme.flow.interruption.InterruptionException.interrupt;

/**
 * Steps whose failures don't fail the run: what depends on them is skipped, and what they were given is told.
 */
class NonFatalContractTest
{
    /* What was told, as "value: cause", and what went through */
    private final Set<String> told = ConcurrentHashMap.newKeySet();
    private final Set<Object> written = ConcurrentHashMap.newKeySet();

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStepsThatRunOnce(Runtimes runtime) throws Exception
    {
        this.assertSkipped(runtime, "null: refused", Flow.from(() -> fail()).nonFatal(this::tell));
        this.assertSkipped(runtime, "1: refused", one().pipe(_ -> fail()).nonFatal(this::tell));
        this.assertSkipped(runtime, "1: refused", one().join(Flow.from(() -> 2), (_, _) -> fail()).nonFatal(this::tell));
        this.assertSkipped(runtime, "1: refused", one().interruptIf(_ -> fail()).nonFatal(this::tell));
        this.assertSkipped(runtime, "1: refused", one().open(_ -> NonFatalContractTest.<InputStream>fail()).nonFatal(this::tell));
        this.assertSkipped(runtime, "1: what an open(…) returns cannot be null", one().open(_ -> (InputStream) null).nonFatal(this::tell));
        this.assertSkipped(runtime, "null: refused", Flow.open(() -> NonFatalContractTest.<InputStream>fail()).nonFatal(this::tell));
        this.assertSkipped(runtime, "null: refused", one().interrupt().orElse(() -> fail()).nonFatal(this::tell));

        runtime.run(one().sink(_ -> fail()).nonFatal(this::tell));
        Assertions.assertEquals(Set.of("1: refused"), this.told);
    }

    /* The one that is missing is a failure of the node that reads it */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAnOptionalInput(Runtimes runtime) throws Exception
    {
        Key<String> key = Input.key(String.class);
        var name = Flow.from(key).nonFatal(letter -> this.told.add(letter.cause().getClass().getName())).orElse(() -> "nobody").collect();

        Assertions.assertEquals("nobody", runtime.run(name).get(name));
        Assertions.assertEquals(Set.of(ExtractionException.class.getName()), this.told);
        Assertions.assertEquals("somebody", runtime.run(Input.of(key, "somebody"), name).get(name));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStepsOfAStream(Runtimes runtime) throws Exception
    {
        var items = Flow.stream(() -> new IterableGenerator<>(range(0, 300))).setMaxParallelism(16);
        var sum = items
            .pipe(failingOn(3)).nonFatal(this::tell)
            .join(Flow.from(() -> 1), (item, one) -> item * one)
            .accumulate((Collection<Integer> all) -> List.copyOf(all))
            .collect()
        ;
        items.sink(item -> this.written.add(failingOn(2).transform(item))).nonFatal();

        Assertions.assertEquals(range(0, 300).stream().filter(i -> i % 3 != 0).toList(), runtime.run(sum).get(sum));
        Assertions.assertEquals(toldOf(range(0, 300), 3), this.told);
        Assertions.assertEquals(Set.copyOf(range(0, 300).stream().filter(i -> i % 2 != 0).toList()), this.written);
    }

    /* As if it had no time: it relates to nothing, and holds nothing back */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testATimeThatCantBeTold(Runtimes runtime) throws Exception
    {
        var items = Flow.stream(() -> new IterableGenerator<>(range(0, 20))).setMaxParallelism(4)
            .timed(i -> Instant.ofEpochSecond(failingOn(5).transform(i)), Watermarks.bounded(Duration.ZERO)).nonFatal(this::tell);

        runtime.run(items.waitFor(Window.before(Duration.ofSeconds(1), timed(range(0, 20)))).sink(this.written::add));

        Assertions.assertEquals(toldOf(range(0, 20), 5), this.told);
        Assertions.assertEquals(Set.copyOf(range(0, 20).stream().filter(i -> i % 5 != 0).toList()), this.written);
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStepsOfRelatedStreams(Runtimes runtime) throws Exception
    {
        var all = range(0, 20);
        var others = Set.copyOf(all.stream().filter(i -> i % 5 != 0).toList());

        var here = Duration.ZERO;
        this.assertOthersGoOn(runtime, others, toldOf(all, 5), timed(all).join(Window.within(here, timed(all)).on(i -> i, i -> i), (i, _) -> failingOn(5).transform(i)).nonFatal(this::tell));
        this.assertOthersGoOn(runtime, others, toldOf(all, 5), timed(all).join(Window.before(here, timed(all)).latest().on(i -> i, i -> i), (i, _) -> failingOn(5).transform(i)).nonFatal(this::tell));
        this.assertOthersGoOn(runtime, others, toldOf(all, 5), timed(all).join(Window.before(here, timed(all)).all().on(i -> i, i -> i), (i, _) -> failingOn(5).transform(i)).nonFatal(this::tell));
        this.assertOthersGoOn(runtime, others, toldOf(all, 5), timed(all).join(Window.latest(timed(all)), (i, _) -> failingOn(5).transform(i)).nonFatal(this::tell));
        this.assertOthersGoOn(runtime, others, toldOf(all, 5), timed(all).join(Window.soFar(timed(all)), (i, _) -> failingOn(5).transform(i)).nonFatal(this::tell));

        /* Told of the items of the window, not of its start */
        this.assertOthersGoOn(runtime, Set.of(5, 10, 15), Set.of("[0, 1, 2, 3, 4]: refused"), timed(all)
            .accumulate(Window.tumbling(Duration.ofSeconds(5)), (_, items) -> items.contains(0) ? NonFatalContractTest.<Integer>fail() : items.iterator().next())
            .nonFatal(letter -> this.told.add(List.copyOf(letter.value()) + ": " + letter.cause().getMessage()))
        );
    }

    /* Neither is a failure: what goes on after a skip does so either way */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAnInterruptionIsntToldAsAFailure(Runtimes runtime) throws Exception
    {
        var value = Flow.from(() -> 1).pipe(_ -> { throw interrupt(); }).nonFatal(this::tell).orElse(() -> 2).collect();

        Assertions.assertEquals(2, runtime.run(value).get(value));
        Assertions.assertEquals(Set.of(), this.told);
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testLettersThatFail(Runtimes runtime) throws Exception
    {
        var full = new IOException("full");
        var error = Assertions.assertThrows(RunException.class, () -> runtime.run(Flow.from(() -> 1).pipe(_ -> fail()).nonFatal(_ -> { throw full; }).sink(this.written::add)));
        Assertions.assertSame(full, error.getCause());
        Assertions.assertEquals("refused", full.getSuppressed()[0].getMessage());

        /* Letters that choose what may go on */
        error = Assertions.assertThrows(RunException.class, () -> runtime.run(Flow.from(() -> 1).pipe(_ -> fail()).nonFatal(letter -> { throw letter.cause(); }).sink(this.written::add)));
        Assertions.assertEquals("refused", error.getCause().getMessage());
        Assertions.assertEquals(0, error.getCause().getSuppressed().length);

        var skipped = Flow.from(() -> 1).pipe(_ -> fail()).nonFatal(_ -> { throw interrupt(); }).orElse(() -> 2).collect();
        Assertions.assertEquals(2, runtime.run(skipped).get(skipped));
        Assertions.assertEquals(Set.of(), this.written);
    }

    /* Only of the step it's said of */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWhatStaysFatal(Runtimes runtime)
    {
        Assertions.assertThrows(RunException.class, () -> runtime.run(Flow.from(() -> 1).nonFatal().pipe(_ -> fail())));
        Assertions.assertThrows(RunException.class, () -> runtime.run(Flow.from(() -> 1).pipe(_ -> fail()).pipe(i -> i).nonFatal()));

        Assertions.assertThrows(StackOverflowError.class, () -> runtime.run(Flow.from(() -> 1).pipe(_ -> { throw new StackOverflowError(); }).nonFatal(this::tell)));
        Assertions.assertEquals(Set.of(), this.told);
    }

    /* What was opened before the failure is closed with its item, as after any other end */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testWhatIsOpenIsClosed(Runtimes runtime) throws Exception
    {
        Set<Integer> closed = ConcurrentHashMap.newKeySet();
        runtime.run(Flow.stream(() -> new IterableGenerator<>(range(0, 20))).setMaxParallelism(4)
            .open(item -> new ByteArrayInputStream(new byte[0])
            {
                @Override
                public void close()
                {
                    closed.add(item);
                }
            })
            .pipe(_ -> fail()).nonFatal()
            .sink(this.written::add)
        );

        Assertions.assertEquals(Set.copyOf(range(0, 20)), closed);
        Assertions.assertEquals(Set.of(), this.written);
    }

    /* A graph of its own each time */
    private static FlowOut<Integer> one()
    {
        return Flow.from(() -> 1);
    }

    private void assertSkipped(Runtimes runtime, String letter, FlowOut<?> node) throws Exception
    {
        this.assertOthersGoOn(runtime, Set.of(), Set.of(letter), node);
        /* What follows can go on without it */
        this.told.clear();
        Assertions.assertDoesNotThrow(() -> runtime.run(anything(node).orElse(() -> "else").sink(this.written::add)));
        Assertions.assertEquals(Set.of("else"), this.written);
        Assertions.assertEquals(Set.of(letter), this.told);
        this.told.clear();
        this.written.clear();
    }

    private void assertOthersGoOn(Runtimes runtime, Set<?> others, Set<String> letters, FlowOut<?> node) throws Exception
    {
        this.told.clear();
        this.written.clear();
        Node sink = anything(node).sink(this.written::add);
        runtime.run(sink);
        Assertions.assertEquals(new HashSet<>(others), this.written);
        Assertions.assertEquals(letters, this.told);
        this.written.clear();
    }

    @SuppressWarnings("unchecked")
    private static FlowOut<Object> anything(FlowOut<?> node)
    {
        return (FlowOut<Object>) node;
    }

    private void tell(DeadLetter<?> letter)
    {
        this.told.add(letter.value() + ": " + letter.cause().getMessage());
    }

    private static <O> O fail() throws IOException
    {
        throw new IOException("refused");
    }

    private static Transformer<Integer, Integer> failingOn(int multiple)
    {
        return i -> i % multiple == 0 ? fail() : i;
    }

    private static Set<String> toldOf(List<Integer> items, int multiple)
    {
        return Set.copyOf(items.stream().filter(i -> i % multiple == 0).map(i -> i + ": refused").toList());
    }

    private static FlowOut<Integer> timed(List<Integer> items)
    {
        return Flow.stream(() -> new IterableGenerator<>(items)).timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO));
    }

    private static List<Integer> range(int from, int to)
    {
        return IntStream.range(from, to).boxed().toList();
    }
}
