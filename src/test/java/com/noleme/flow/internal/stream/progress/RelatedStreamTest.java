package com.noleme.flow.internal.stream.progress;

import com.noleme.flow.Watermarks;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.watch.Watch;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * How far a stream is read when others look into it. The orders look into the rates up to a minute after their time, and there
 * is a rate each second.
 */
class RelatedStreamTest
{
    private static final int AHEAD_AT_MOST = 10_000;
    private static final Duration IDLE_AFTER = Duration.ofSeconds(30);

    private final RelatedStream orders = this.stream("orders", Duration.ofSeconds(5));
    private final RelatedStream rates = this.stream("rates", Duration.ZERO);
    /* The time of the last rate */
    private int second;
    private Instant now = Instant.EPOCH;

    @BeforeEach
    void setUp()
    {
        read(this.orders, 100);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void testItIsReadUntilItIsFarAhead(boolean waits)
    {
        this.lookIntoRates(waits);

        Assertions.assertEquals(161 + AHEAD_AT_MOST, this.readRates());
    }

    @Test
    void testItGoesOnOnceTheOthersNeedMore()
    {
        this.lookIntoRates(true);
        this.readRates();

        read(this.orders, this.second - 61);
        Assertions.assertTrue(this.rates.isHeldBack(), "the last order already has what it needs");
        read(this.orders, this.second - 60);
        Assertions.assertFalse(this.rates.isHeldBack());
        Assertions.assertEquals(this.second + 1 + AHEAD_AT_MOST, this.readRates());
    }

    /* The next order may come in a second or in an hour. If it waits, the rates are read then. If it doesn't, it needs the last one */
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void testTheOthersHaveNothingForNow(boolean waits)
    {
        this.lookIntoRates(waits);
        this.readRates();

        this.orders.quiet();
        Assertions.assertEquals(waits, this.rates.isHeldBack());
        read(this.orders, 101);
        Assertions.assertTrue(this.rates.isHeldBack());
    }

    @Test
    void testTheOthersAreOverOrIdle()
    {
        this.lookIntoRates(true);
        this.readRates();

        this.orders.quiet();
        this.now = this.now.plus(IDLE_AFTER);
        this.orders.quiet();
        Assertions.assertFalse(this.rates.isHeldBack());
        read(this.orders, 101);
        read(this.rates, ++this.second);
        this.readRates();
        this.orders.end(true);
        Assertions.assertFalse(this.rates.isHeldBack());
    }

    /* A halt has to be seen, however much there is to read of what it ends */
    @Test
    void testASignalIsntHeldBack()
    {
        this.lookIntoRates(true);
        this.rates.endsAnother();
        for (int i = 0; i < 2 * AHEAD_AT_MOST; i++)
            read(this.rates, i);

        Assertions.assertFalse(this.rates.isHeldBack());
    }

    /* Steps run at the same time: the generator may be done before the last items have told their time */
    @Test
    void testAWatchIsToldNothingMoreOnceItIsOver()
    {
        List<Instant> reached = new ArrayList<>();
        var watch = new Watch()
        {
            @Override
            public void reached(NodeId stream, Instant watermark)
            {
                reached.add(watermark);
            }

            @Override
            public void over(NodeId stream)
            {
                reached.clear();
            }
        };
        var stream = new RelatedStream(new NodeId("orders", Optional.empty(), "orders"), Optional.of(Watermarks.bounded(Duration.ZERO)), () -> this.now, watch);

        var first = stream.open(Optional.empty());
        var last = stream.open(Optional.empty());
        stream.timed(first, Optional.of(Instant.ofEpochSecond(1)));
        Assertions.assertEquals(List.of(Instant.ofEpochSecond(1)), reached);

        stream.end(true);
        stream.timed(last, Optional.of(Instant.ofEpochSecond(2)));
        Assertions.assertEquals(List.of(), reached);
    }

    private void lookIntoRates(boolean waits)
    {
        this.rates.lookedIntoBy(this.orders, Duration.ofMinutes(1), waits);
    }

    /**
     * Reads rates until they are held back.
     *
     * @return the time of the last one
     */
    private int readRates()
    {
        while (!this.rates.isHeldBack())
            read(this.rates, ++this.second);
        return this.second;
    }

    private static void read(RelatedStream stream, int second)
    {
        stream.timed(stream.open(Optional.empty()), Optional.of(Instant.ofEpochSecond(second)));
    }

    private RelatedStream stream(String name, Duration lateness)
    {
        return new RelatedStream(new NodeId(name, Optional.empty(), name), Optional.of(Watermarks.bounded(lateness).idleAfter(IDLE_AFTER)), () -> this.now, Watch.NONE);
    }
}
