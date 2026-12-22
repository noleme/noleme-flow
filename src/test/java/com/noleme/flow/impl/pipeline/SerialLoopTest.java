package com.noleme.flow.impl.pipeline;

import com.noleme.flow.Flow;
import com.noleme.flow.Window;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.internal.compiler.Compiler;
import com.noleme.flow.internal.heap.Heap;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.OutputMap;
import com.noleme.flow.node.Node;
import com.noleme.flow.state.Codec;
import com.noleme.flow.state.Codecs;
import com.noleme.flow.state.Storage;
import com.noleme.flow.state.store.MapStore;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;

/**
 * How the serial loop runs related streams, as far as only its own order of turns and its heap can tell. What they
 * compute is up to the contract tests.
 */
class SerialLoopTest
{
    private final List<String> calls = new ArrayList<>();

    /* One activation each, in compile order, and an item runs to its end within its turn */
    @Test
    void testRelatedStreamsTakeTurns() throws Exception
    {
        var other = Flow.stream(() -> this.numbers("other", 3)).name("other");
        other.sink(i -> this.calls.add("other sink " + i));
        var stream = Flow.stream(() -> this.numbers("stream", 1)).name("stream").join(Window.soFar(other), (i, latest) -> i + "/" + latest.orElse(0));
        var sink = stream.sink(joined -> this.calls.add("stream sink " + joined));

        this.run(sink, _ -> true);

        Assertions.assertEquals(
            List.of("stream", "stream sink 1/0", "other", "other sink 1", "stream", "other", "other sink 2", "other", "other sink 3", "other"),
            this.calls
        );
    }

    /* A stream that declines its turn is offered it again, so any order can be followed */
    @Test
    void testTheOrderOfTurnsIsAStrategy() throws Exception
    {
        var other = Flow.stream(() -> this.numbers("other", 2)).name("other");
        other.sink(_ -> {});
        var stream = Flow.stream(() -> this.numbers("stream", 2)).name("stream").join(Window.soFar(other), (i, latest) -> i + "/" + latest.orElse(0));
        var sink = stream.sink(joined -> this.calls.add("stream sink " + joined));

        var order = new ArrayList<>(List.of("other", "stream", "other", "other", "stream", "stream"));
        this.run(sink, generator -> {
            if (!generator.name().orElseThrow().equals(order.getFirst()))
                return false;
            order.removeFirst();
            return true;
        });

        Assertions.assertEquals(List.of(), order);
        Assertions.assertEquals(List.of("other", "stream", "stream sink 1/1", "other", "other", "stream", "stream sink 2/2", "stream"), this.calls);
    }

    /* Once what they serve is over, through another stream or not, side-only streams aren't activated again */
    @Test
    void testSideOnlyStreamsAreNotAskedForMore() throws Exception
    {
        var far = Flow.stream(() -> this.numbers("far", 100));
        var near = Flow.stream(() -> this.numbers("near", 100)).join(Window.soFar(far), (i, _) -> i);
        var sink = Flow.stream(() -> this.numbers("stream", 2)).join(Window.soFar(near), (i, _) -> i).sink(_ -> {});

        this.run(sink, _ -> true);

        /* The stream's third call ends it, in a round where it goes first */
        Assertions.assertEquals(3, Collections.frequency(this.calls, "stream"));
        Assertions.assertEquals(2, Collections.frequency(this.calls, "near"));
        Assertions.assertEquals(2, Collections.frequency(this.calls, "far"));
    }

    /* It serves two streams: the first to end doesn't take it from the other */
    @Test
    void testASideOnlyStreamGoesOnUntilTheLastStreamItServesIsOver() throws Exception
    {
        var other = Flow.stream(() -> this.numbers("other", 100));
        var first = Flow.stream(() -> this.numbers("first", 1)).join(Window.soFar(other), (i, _) -> i).accumulate();
        var second = Flow.stream(() -> this.numbers("second", 5)).join(Window.soFar(other), (_, latest) -> latest.orElse(0)).accumulate();
        var sink = first.join(second, (_, values) -> values).sink(values -> this.calls.add("" + values));

        this.run(sink, _ -> true);

        /* The turns go first, other, second: five items, then the round in which the second one ends */
        Assertions.assertEquals(6, Collections.frequency(this.calls, "other"));
        Assertions.assertEquals("[1, 2, 3, 4, 5]", this.calls.getLast());
    }

    /* Each instance of a nested stream numbers its items from 0, which is how a store knows them */
    @Test
    void testItemsAreNumberedWithinTheirStream() throws Exception
    {
        var store = new MapStore();
        var items = new HashSet<List<Long>>();
        var inner = Flow.stream(() -> this.numbers("outer", 2)).stream(_ -> this.numbers("inner", 2));
        /* The accumulator keeps the generated values stored until the inner stream ends */
        inner.sink(_ -> store.keys().forEach(key -> items.add(key.item())));
        var flow = Compiler.compile(List.of(inner.accumulate().sink(_ -> {})));
        var codecs = Codecs.of(Integer.class, Codec.of(i -> new byte[] { i.byteValue() }, bytes -> (int) bytes[0]));

        new SerialLoop(flow, Heap.factory(flow, Optional.of(new Storage(_ -> store, codecs)))).run(Input.empty(), new OutputMap());

        Assertions.assertEquals(Set.of(List.of(0L, 0L), List.of(0L, 1L), List.of(1L, 0L), List.of(1L, 1L)), items);
    }

    /* Nothing is created for a stream whose input was interrupted, nor for one that only serves it */
    @Test
    void testAStreamThatDoesntStartKeepsTheOneThatServesItFromStarting() throws Exception
    {
        var control = Flow.stream(() -> this.numbers("control", 1));
        var sink = Flow.from(() -> 1).interrupt()
            .stream(_ -> this.numbers("stream", 1))
            .until(control, i -> i == 1)
            .sink(_ -> {})
        ;

        this.run(sink, _ -> true);

        Assertions.assertEquals(List.of(), this.calls);
    }

    /* A signal in the first turn ends a stream that hasn't had its own */
    @Test
    void testAStreamCanEndBeforeItStarts() throws Exception
    {
        var control = Flow.stream(() -> this.numbers("control", 1)).name("control");
        var sink = Flow.stream(() -> this.numbers("stream", 1)).name("stream").until(control, i -> i == 1).sink(_ -> {});

        this.run(sink, generator -> !generator.name().orElseThrow().equals("stream"));

        Assertions.assertEquals(List.of("control"), this.calls);
    }

    /* A value read through Latest outlives its item, until the next one replaces it, or the run ends */
    @Test
    void testOneLatestValueIsHeldAtATime() throws Exception
    {
        var heap = new Heap();
        var held = new ArrayList<Integer>();
        var other = Flow.stream(() -> this.numbers("other", 50));
        var sink = Flow.stream(() -> this.numbers("stream", 50))
            .join(Window.soFar(other), (i, latest) -> i + latest.orElse(0))
            .sink(_ -> held.add(heap.size()))
        ;

        new SerialLoop(Compiler.compile(List.of(sink)), () -> heap).run(Input.empty(), new OutputMap());

        Assertions.assertEquals(50, held.size());
        Assertions.assertTrue(Collections.max(held) <= 1, held::toString);
        Assertions.assertEquals(1, heap.size());
        Assertions.assertFalse(heap.holdsItemValues());
    }

    /* If both nodes have a value, the one that isn't taken doesn't stay there until the run ends */
    @Test
    void testAValueThatIsntTakenIsLetGoOf() throws Exception
    {
        var heap = new Heap();
        var held = new ArrayList<Integer>();
        var sink = Flow.from(() -> 1).or(Flow.from(() -> 2)).sink(_ -> held.add(heap.size()));

        new SerialLoop(Compiler.compile(List.of(sink)), () -> heap).run(Input.empty(), new OutputMap());

        Assertions.assertEquals(List.of(0), held);
    }

    /* Its generator waits each time, as for a queue that is empty: the others would wait with it at each of their items */
    @Test
    void testAQuietStreamDoesntSlowTheOthersDown() throws Exception
    {
        var quiet = Flow.stream(() -> this.quiet("quiet", Integer.MAX_VALUE));
        var sink = Flow.stream(() -> this.numbers("stream", 200)).until(quiet, _ -> true).sink(_ -> {});

        this.run(sink);

        Assertions.assertEquals(201, Collections.frequency(this.calls, "stream"));
        Assertions.assertTrue(Collections.frequency(this.calls, "quiet") < 50, () -> "asked " + Collections.frequency(this.calls, "quiet") + " times");
    }

    /* Otherwise this would never end */
    @Test
    @Timeout(20)
    void testAQuietStreamIsStillHeardWhileOthersHaveItems() throws Exception
    {
        var signal = Flow.stream(() -> this.quiet("signal", 3));
        var sink = Flow.stream(() -> this.numbers("stream", Integer.MAX_VALUE)).until(signal, _ -> true).sink(_ -> {});

        this.run(sink);

        Assertions.assertEquals(4, Collections.frequency(this.calls, "signal"));
    }

    /* None can rely on the items of another to be asked again */
    @Test
    @Timeout(20)
    void testStreamsThatAreAllQuietAreAskedAgain() throws Exception
    {
        var signal = Flow.stream(() -> this.quiet("signal", 5));
        var sink = Flow.stream(() -> this.quiet("stream", Integer.MAX_VALUE)).until(signal, _ -> true).sink(_ -> {});

        this.run(sink);

        Assertions.assertEquals(6, Collections.frequency(this.calls, "signal"));
        Assertions.assertEquals(5, Collections.frequency(this.calls, "stream"), 1);
    }

    private void run(Node node) throws Exception
    {
        new SerialLoop(Compiler.compile(List.of(node)), Heap::new).run(Input.empty(), new OutputMap());
    }

    private void run(Node node, Predicate<NodeId> turns) throws Exception
    {
        new SerialLoop(Compiler.compile(List.of(node)), Heap::new, Optional.of(turns), InstantSource.system()).run(Input.empty(), new OutputMap());
    }

    /**
     * Generates 1 to {@code last}, and records each call under {@code name}.
     */
    private Generator<Integer> numbers(String name, int last)
    {
        int[] next = { 0 };
        return () -> {
            this.calls.add(name);
            return next[0] < last ? Next.item(++next[0]) : Next.end();
        };
    }

    /**
     * Waits for nothing {@code skips} times, then generates items without end, and records each call under {@code name}.
     */
    private Generator<Integer> quiet(String name, int skips)
    {
        int[] asked = { 0 };
        return () -> {
            this.calls.add(name);
            if (asked[0]++ >= skips)
                return Next.item(asked[0]);
            Thread.sleep(10);
            return Next.skip();
        };
    }
}
