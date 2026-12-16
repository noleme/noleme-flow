package com.noleme.flow.internal.stream.progress;

import com.noleme.flow.Watermarks;
import com.noleme.flow.internal.model.EventTime;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.stream.StreamGroup;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.Optional;

/**
 * What the log tells of a stream, mostly what may explain why a run doesn't go on. It only tells what lasts, and doesn't
 * tell it again each time it's asked. Every duration here is in wall-clock time.
 */
public final class StreamLog
{
    private final NodeId generator;
    private final InstantSource clock;
    /* If another one is too far behind, since when, and whether the log tells it */
    private Optional<Instant> heldBackSince = Optional.empty();
    private boolean isHeldBackTold;
    private boolean isGoingOnTold;
    private long late;
    /* When it last told these */
    private Optional<Instant> lateTold = Optional.empty();
    private Optional<Instant> idleTold = Optional.empty();

    /* What lasts for that long is told, and what comes again and again is told that often */
    private static final Duration A_WHILE = Duration.ofMinutes(1);

    /* The group's, which is what a log's configuration names */
    private static final Logger logger = LoggerFactory.getLogger(StreamGroup.class);

    StreamLog(NodeId generator, InstantSource clock)
    {
        this.generator = generator;
        this.clock = clock;
    }

    /**
     * A stream was told to end.
     */
    public record Told(NodeId generator, Instant at) {}

    /**
     * The stream becomes idle.
     *
     * @param quiet for how long it has brought nothing
     */
    void idle(Duration quiet, Instant now)
    {
        if (!isDue(this.idleTold, now))
            return;
        this.idleTold = Optional.of(now);
        logger.info("{} has brought nothing for {}: what waits for it goes on without it", this.generator, quiet.compareTo(Duration.ofSeconds(1)) < 0 ? quiet.toMillis() + " ms" : quiet.toSeconds() + " s");
    }

    /**
     * The stream is still read, although another one was told to end. It may be meant, or what keeps the run from ending.
     */
    public void goesOn(Told ended)
    {
        if (this.isGoingOnTold)
            return;
        var since = Duration.between(ended.at(), this.clock.instant());
        if (since.compareTo(A_WHILE) < 0)
            return;
        this.isGoingOnTold = true;
        logger.info("{} is still read, {} s after {} was told to end: it has a use of its own, such as a sink, so it goes on to its own end. To end it too, give it an until(…)", this.generator, since.toSeconds(), ended.generator());
    }

    void late(RelatedItem item)
    {
        this.late++;
        logger.debug("Item {} is late: its time is {}, and its stream was at {}", item.scope(), item.time(), item.before());
        var now = this.clock.instant();
        if (isDue(this.lateTold, now))
        {
            this.lateTold = Optional.of(now);
            logger.warn("Late items in {}: {} so far. The last one is of {}, and the stream was at {} already", this.generator, this.late, item.time(), item.before());
        }
    }

    /**
     * @param watermark how far the stream is
     * @param other the one it can't be read further than for now
     */
    void heldBack(Instant watermark, RelatedStream other)
    {
        var now = this.clock.instant();
        if (this.heldBackSince.isEmpty())
            this.heldBackSince = Optional.of(now);
        if (this.isHeldBackTold || Duration.between(this.heldBackSince.get(), now).compareTo(A_WHILE) < 0)
            return;
        this.isHeldBackTold = true;
        logger.warn("{} hasn't been read for {} s: it's at {}, and waits for {}, which {}{}",
            this.generator,
            A_WHILE.toSeconds(),
            watermark,
            other.generator(),
            other.watermark().equals(EventTime.NONE_YET) ? "has brought nothing yet" : "is at " + other.watermark(),
            other.watermarks().flatMap(Watermarks::idleAfter).isPresent() ? "" : ". If that one may stay quiet, give its time an idleAfter"
        );
    }

    void notHeldBack()
    {
        this.heldBackSince = Optional.empty();
        this.isHeldBackTold = false;
    }

    /**
     * @return how many late items it told of
     */
    public long lateItems()
    {
        return this.late;
    }

    private static boolean isDue(Optional<Instant> last, Instant now)
    {
        return last.isEmpty() || Duration.between(last.get(), now).compareTo(A_WHILE) >= 0;
    }
}
