package com.noleme.flow.internal.stream.window;

import com.noleme.flow.internal.model.EventTime;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.stream.progress.Change;
import com.noleme.flow.internal.stream.progress.Changes;
import com.noleme.flow.internal.stream.progress.Gate;
import com.noleme.flow.internal.stream.progress.RelatedItem;
import com.noleme.flow.internal.stream.progress.RelatedStream;

import java.util.Comparator;

/**
 * The windows of a {@link Step.Match}: each item is kept until the other stream is past those it could match.
 */
public final class MatchWindows implements Windowing
{
    private final Step.Span span;
    private final RelatedStream output;
    private final Gate leftGate;
    private final Gate rightGate;
    private final KeptSide left;
    private final KeptSide right;
    private final Changes changes;
    /* Items that join were dropped before all they could match had come */
    private boolean isCutShort;

    public MatchWindows(Step.Match step, RelatedStream output, Gate leftGate, Gate rightGate, Changes changes)
    {
        this.span = step.span();
        this.output = output;
        this.leftGate = leftGate;
        this.rightGate = rightGate;
        this.left = new KeptSide(step.left(), step.span(), changes);
        this.right = new KeptSide(step.right(), step.span().reversed(), changes);
        this.changes = changes;
    }

    /**
     * What is read of a stream further than its items can match would only wait here.
     */
    public void limitStreams()
    {
        this.leftGate.stream().limit(this.rightGate.stream(), this.span.before());
        this.rightGate.stream().limit(this.leftGate.stream(), this.span.after());
    }

    /**
     * The key of an item that joins is known.
     *
     * @return whether the item is kept
     */
    public boolean addLeft(RelatedItem item, Object key)
    {
        return this.add(item, key, true);
    }

    /**
     * The key of an item to join with is known.
     *
     * @return whether the item is kept
     */
    public boolean addRight(RelatedItem item, Object key)
    {
        return this.add(item, key, false);
    }

    private boolean add(RelatedItem item, Object key, boolean isLeft)
    {
        if (item.isLate())
            return false;

        var entry = (isLeft ? this.left : this.right).add(item, key);
        if (this.output.isOver())
            return true;
        var matches = (isLeft ? this.right : this.left).neededBy(item, key).stream()
            .sorted(Comparator.comparing(match -> match.item.index()))
            .toList()
        ;
        for (var match : matches)
        {
            entry.matched = true;
            match.matched = true;
            var made = this.output.openAt(EventTime.max(item.time(), match.time));
            made.setLane((isLeft ? item : match.item).lane());
            this.changes.add(new Change.Matched(
                made,
                this.left.slot(isLeft ? item : match.item),
                this.right.slot(isLeft ? match.item : item)
            ));
        }
        return true;
    }

    @Override
    public boolean advance()
    {
        if (this.output.isOver())
            return this.left.release(this.output.isComplete()) | this.right.release(this.output.isComplete());

        boolean moved = this.expire() | this.cutShort();
        moved |= this.follow();
        /* Nothing is left to match. The other side may go on, for others */
        if (this.leftGate.isClosed() && this.left.isEmpty())
        {
            this.output.end(this.leftGate.isComplete() && !this.isCutShort);
            moved = true;
        }
        return moved;
    }

    /**
     * Lets go of what can't match anything to come.
     */
    private boolean expire()
    {
        return this.right.expire(this.leftGate.seenFrom(this.rightGate), true)
            | this.left.expire(this.rightGate.isIdle() && this.leftGate.isComplete() ? EventTime.COMPLETE : this.rightGate.seenFrom(this.leftGate), true)
        ;
    }

    /**
     * Drops what could match items that this run doesn't bring.
     */
    private boolean cutShort()
    {
        boolean moved = this.leftGate.isCutShort() && this.right.release(false);
        /* Nothing else would end what is left of a stream that is over, if the other one stays quiet, or gets no further */
        boolean isLeftCutShort = this.rightGate.isCutShort()
            || this.rightGate.isIdle() && this.leftGate.isCutShort()
            || this.rightGate.isStuck() && this.leftGate.isClosed()
        ;
        if (isLeftCutShort && this.left.release(false))
        {
            this.isCutShort = true;
            moved = true;
        }
        return moved;
    }

    /**
     * Its stream is as far as the last of the two. One that is idle isn't waited for.
     */
    private boolean follow()
    {
        boolean isLeftIdle = this.leftGate.isIdle();
        boolean isRightIdle = this.rightGate.isIdle();
        this.output.follow(
            (isLeftIdle || isRightIdle) && (isLeftIdle || this.leftGate.isComplete()) && (isRightIdle || this.rightGate.isComplete()),
            EventTime.min(this.leftGate.farthest(), this.rightGate.farthest())
        );
        if (this.output.isIdle())
            return false;
        return this.output.reach(isLeftIdle ? this.rightGate.watermark()
            : isRightIdle ? this.leftGate.watermark()
            : EventTime.min(this.leftGate.watermark(), this.rightGate.watermark())
        );
    }
}
