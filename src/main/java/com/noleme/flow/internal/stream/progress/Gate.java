package com.noleme.flow.internal.stream.progress;

import com.noleme.flow.internal.model.EventTime;
import com.noleme.flow.internal.model.NodeId;

import java.time.Instant;
import java.util.HashSet;
import java.util.Set;

/**
 * How far a stream is at one of its steps, which others look at.
 */
public final class Gate
{
    private final NodeId step;
    private final RelatedStream stream;
    /* Every item before this one has passed */
    private long next;
    /* The items after it that have */
    private final Set<Long> ahead = new HashSet<>();
    /* The items that never will, although they would have if another stream had gone on */
    private final Set<Long> missed = new HashSet<>();

    public Gate(NodeId step, RelatedStream stream)
    {
        this.step = step;
        this.stream = stream;
    }

    NodeId step()
    {
        return this.step;
    }

    public RelatedStream stream()
    {
        return this.stream;
    }

    public void pass(long index)
    {
        if (index < this.next)
            return;
        this.ahead.add(index);
        while (this.ahead.remove(this.next))
            this.next++;
    }

    void startAt(long index)
    {
        this.next = index;
    }

    public void miss(long index)
    {
        this.missed.add(index);
    }

    boolean isPassed(long index)
    {
        return index < this.next;
    }

    public Instant watermark()
    {
        if (this.next < this.stream.items())
            return this.stream.watermarkBefore(this.next);
        return this.stream.isComplete() ? EventTime.COMPLETE : this.stream.watermark();
    }

    /**
     * An idle stream counts as being as far as the one that looks at it, while more comes of that one: what is kept of it
     * would only grow.
     */
    public Instant seenFrom(Gate other)
    {
        return this.isIdle() && !other.isClosed() ? EventTime.max(this.watermark(), other.watermark()) : this.watermark();
    }

    /**
     * An item that came while its stream was idle changes nothing until it has a time.
     */
    public boolean isIdle()
    {
        return this.stream.isIdle() && !this.stream.isOver() && this.next >= this.stream.told();
    }

    /**
     * @return whether no item is to come
     */
    public boolean isClosed()
    {
        return this.stream.isOver() && this.gone() == this.stream.items();
    }

    public boolean isComplete()
    {
        return this.isClosed() && this.stream.isComplete() && this.missed.isEmpty();
    }

    /**
     * @return whether no item is to come in this run, although there would be some in another
     */
    public boolean isCutShort()
    {
        return this.isClosed() && !this.isComplete();
    }

    /**
     * @return how far the stream can get at this step in this run, whatever comes of it: no further than where it stopped, nor
     *         than the first item that never passes. An endless stream may go on, and get nowhere
     */
    public Instant farthest()
    {
        if (this.missed.contains(this.next))
            return this.watermark();
        /* Its last items may still say that it got further */
        if (this.stream.isOver() && this.stream.told() == this.stream.items())
            return this.stream.isComplete() ? EventTime.COMPLETE : this.stream.watermark();
        return EventTime.max(this.stream.farthest(), this.stream.watermark());
    }

    /**
     * @return whether the stream is as far as it can get, with nothing on its way
     */
    public boolean isStuck()
    {
        return this.missed.contains(this.next) || this.gone() >= this.stream.items() && !this.farthest().isAfter(this.watermark()) && !this.isComplete();
    }

    /**
     * @return how many items aren't on their way any more: they have passed, or never will
     */
    private long gone()
    {
        return this.next + this.ahead.size() + this.missed.size();
    }
}
