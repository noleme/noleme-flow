package com.noleme.flow.impl.pipeline;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Watermarks;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.internal.compiler.Compiler;
import com.noleme.flow.internal.heap.Heap;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.OutputMap;
import com.noleme.flow.node.Node;
import com.noleme.flow.stream.StreamGenerator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.List;
import java.util.function.IntFunction;

/**
 * A run that waits, or that leaves something out, says so in its log, with the names of its streams, and not again and again.
 */
class StreamLogTest
{
    private static final Duration A_SECOND = Duration.ofSeconds(1);

    private Instant now = Instant.EPOCH;

    /* One record comes from a clock that is 10 years ahead: every record after it is late */
    @Test
    void testLateItems() throws Exception
    {
        var sales = this.stream("sales", 200, i -> Next.item(i == 10 ? Instant.parse("2036-12-22T09:11:00Z") : Instant.ofEpochSecond(i)));

        var log = this.run(sales.timed(at -> at, Watermarks.bounded(A_SECOND)).name("sales@").sink(_ -> {}), sales.until(this.stream("control", 1, _ -> Next.skip()), _ -> true));

        /* One line for the first of them, then one a minute */
        Assertions.assertEquals(4, log.size(), log::toString);
        Assertions.assertTrue(log.getFirst().matches("WARN Late items in sales\\(StreamLogTest.java:\\d+\\): 1 so far\\. The last one is of 1970-01-01T00:00:11Z, and the stream was at 2036-12-22T09:10:59Z already"), log::toString);
        Assertions.assertTrue(log.get(1).contains(": 61 so far."), log::toString);
    }

    /* A topic that is quiet, then has something, and so on: one line a minute is enough */
    @Test
    void testAQuietStream() throws Exception
    {
        var plans = this.stream("plans", 100, i -> i % 10 == 0 ? Next.item(Instant.ofEpochSecond(i)) : Next.skip()).timed(at -> at, Watermarks.bounded(A_SECOND).idleAfter(Duration.ofSeconds(5)));

        var clicks = this.stream("clicks", 90, i -> Next.item(Instant.ofEpochSecond(i))).timed(at -> at, Watermarks.bounded(A_SECOND));

        var log = this.run(clicks.waitFor(plans).sink(_ -> {}));

        /* It was quiet about 9 times, over 3 minutes */
        Assertions.assertEquals(3, Duration.between(Instant.EPOCH, this.now).toMinutes());
        Assertions.assertEquals(3, log.size(), log::toString);
        Assertions.assertTrue(log.getFirst().matches("INFO plans\\(StreamLogTest.java:\\d+\\) has brought nothing for 5 s: what waits for it goes on without it"), log::toString);
    }

    /* The orders are told to end, and nobody thought of the payments, which have a sink */
    @Test
    void testAStreamThatGoesOnAfterAnotherWasToldToEnd() throws Exception
    {
        var control = this.stream("control", 1, _ -> Next.item(Instant.EPOCH));
        var orders = this.stream("orders", 1_000, i -> Next.item(Instant.ofEpochSecond(i))).until(control, _ -> true);
        var payments = this.stream("payments", 200, i -> Next.item(Instant.ofEpochSecond(i)));
        var archived = payments.timed(at -> at, Watermarks.bounded(A_SECOND)).sink(_ -> {});

        var log = this.run(orders.timed(at -> at, Watermarks.bounded(A_SECOND)).waitFor(archived).sink(_ -> {}));

        Assertions.assertEquals(1, log.size(), log::toString);
        Assertions.assertTrue(log.getFirst().matches("INFO payments\\(\\S+\\) is still read, 60 s after orders\\(\\S+\\) was told to end: it has a use of its own, such as a sink, so it goes on to its own end\\. To end it too, give it an until\\(…\\)"), log::toString);
    }

    /* The clicks can't go on without the plans, which bring nothing, and don't say when that means that there is nothing */
    @Test
    void testAStreamThatIsHeldBack() throws Exception
    {
        var plans = this.stream("plans", 200, _ -> Next.skip()).timed(at -> at, Watermarks.bounded(A_SECOND));

        var log = this.run(this.clicks().waitFor(plans).sink(_ -> {}));

        Assertions.assertEquals(1, log.size(), log::toString);
        Assertions.assertTrue(log.getFirst().matches("WARN clicks\\(\\S+\\) hasn't been read for 60 s: it's at 1970-01-01T00:00:00Z, and waits for plans\\(\\S+\\), which has brought nothing yet\\. If that one may stay quiet, give its time an idleAfter"), log::toString);
    }

    private FlowOut<Instant> clicks()
    {
        int[] next = { 0 };
        return Flow.stream(() -> () -> next[0] < 50 ? Next.item(Instant.ofEpochSecond(++next[0])) : Next.end()).name("clicks").timed(at -> at, Watermarks.bounded(A_SECOND));
    }

    /**
     * A stream that takes a second for each answer.
     */
    private StreamGenerator<?, Instant> stream(String name, int answers, IntFunction<Next<Instant>> answer)
    {
        int[] next = { 0 };
        var stream = Flow.stream(() -> () -> {
            this.now = this.now.plus(A_SECOND);
            return next[0] < answers ? answer.apply(next[0]++) : Next.<Instant>end();
        });
        stream.name(name);
        return stream;
    }

    /**
     * @return what the run tells of its streams, apart from what is only for debugging, and from its last line
     */
    private List<String> run(Node... nodes) throws Exception
    {
        InstantSource clock = () -> this.now;
        var loop = new SerialLoop(Compiler.compile(List.of(nodes)), Heap::new, clock);
        var console = System.err;
        var log = new ByteArrayOutputStream();
        System.setErr(new PrintStream(log, true, StandardCharsets.UTF_8));
        try {
            loop.run(Input.empty(), new OutputMap());
        }
        finally {
            System.setErr(console);
        }
        return log.toString(StandardCharsets.UTF_8).lines()
            .filter(line -> line.contains("StreamGroup - ") && line.matches(".* (INFO|WARN) .*") && !line.contains(" are over: "))
            .map(line -> line.replaceFirst(".* (INFO|WARN) .*StreamGroup - ", "$1 "))
            .toList()
        ;
    }
}
