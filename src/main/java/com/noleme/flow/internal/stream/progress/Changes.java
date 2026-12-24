package com.noleme.flow.internal.stream.progress;

import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.stream.StreamGroup;
import com.noleme.flow.internal.watch.Watch;
import com.noleme.flow.listener.FlowEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayDeque;
import java.util.Optional;
import java.util.Queue;

/**
 * The changes that the loop hasn't taken yet, and the count of what windows keep, which the last of them bring down.
 */
public final class Changes
{
    private final Queue<Change> changes = new ArrayDeque<>();
    private final Watch watch;
    /* What the run did, for its log */
    private long unmatched;
    private long dropped;
    private int kept;
    private int mostKept;

    /* The group's, which is what a log's configuration names */
    private static final Logger logger = LoggerFactory.getLogger(StreamGroup.class);

    public Changes(Watch watch)
    {
        this.watch = watch;
    }

    public void add(Change change)
    {
        this.changes.add(change);
    }

    public Optional<Change> poll()
    {
        return Optional.ofNullable(this.changes.poll());
    }

    public boolean isEmpty()
    {
        return this.changes.isEmpty();
    }

    /**
     * That many windows keep the same value: each lets go of it on its own.
     */
    public void keep(int windows)
    {
        this.kept += windows;
        this.mostKept = Math.max(this.mostKept, this.kept);
    }

    /**
     * A window stops keeping a value.
     *
     * @param step the window's, or that of the side the value is on
     * @param isDone whether nothing more was to come of it, or it's cut short
     */
    public void release(Slot value, NodeId step, boolean isDone)
    {
        this.kept--;
        if (!isDone)
        {
            this.dropped++;
            this.watch.missed(step, FlowEvent.Reason.DROPPED);
            logger.debug("The value of {} is dropped: what it was kept for doesn't come in this run", value);
        }
        this.changes.add(new Change.Released(value, isDone));
    }

    /**
     * What an item waits for at a step doesn't come in this run.
     */
    public void abandon(RelatedItem item, NodeId step)
    {
        this.dropped++;
        this.watch.missed(step, FlowEvent.Reason.DROPPED);
        logger.debug("Item {} waits at {} for what this run doesn't bring: it goes no further", item.scope(), step);
        this.changes.add(new Change.Abandoned(item, step));
    }

    /**
     * An item goes from a window without having matched anything.
     */
    public void unmatched(RelatedItem item, NodeId step)
    {
        this.unmatched++;
        this.watch.missed(step, FlowEvent.Reason.UNMATCHED);
        logger.debug("Item {} matched nothing at {}", item.scope(), step);
    }

    /**
     * @return what the run did, as its log tells it
     */
    public String summary()
    {
        return this.unmatched + " unmatched, " + this.dropped + " dropped, " + this.mostKept + " kept at most";
    }
}
