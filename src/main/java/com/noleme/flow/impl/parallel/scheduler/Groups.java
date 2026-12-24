package com.noleme.flow.impl.parallel.scheduler;

import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.model.Unit;
import com.noleme.flow.internal.stream.StreamGroup;
import com.noleme.flow.internal.stream.progress.RelatedItem;
import com.noleme.flow.internal.watch.Watch;

import java.time.InstantSource;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The groups of related streams of a run, which learn from it what happens to their items.
 */
final class Groups
{
    private final Topology topology;
    private final Streams streams;
    /* Tells for how long a stream has been quiet */
    private final InstantSource clock;
    private final Watch watch;
    /* By generator, the group of each related stream, once it started */
    private final Map<NodeId, StreamGroup> groups = new HashMap<>();
    private final Set<StreamGroup> open = new LinkedHashSet<>();

    Groups(Topology topology, Streams streams, InstantSource clock, Watch watch)
    {
        this.watch = watch;
        this.topology = topology;
        this.streams = streams;
        this.clock = clock;
    }

    void open(Unit.Group group)
    {
        var related = new StreamGroup(this.topology.flow(), group, this.clock, this.watch);
        this.open.add(related);
        group.segments().forEach(segment -> this.groups.put(segment.generator(), related));
    }

    /**
     * @return the groups whose streams aren't all closed
     */
    Set<StreamGroup> open()
    {
        return this.open;
    }

    boolean isRestarting(StreamKey stream)
    {
        return this.of(stream).filter(StreamGroup::isRestarting).isPresent();
    }

    /**
     * Replaces the groups that start over, and have nothing left in progress.
     *
     * @return what tells it, for each of them
     */
    List<Command> restartDrained()
    {
        var restarted = new ArrayList<Command>();
        for (StreamGroup group : List.copyOf(this.open))
        {
            if (!group.isRestarting())
                continue;
            var streams = group.generators().stream().map(generator -> this.streams.get(StreamKey.ofRoot(generator))).filter(stream -> !stream.isOver()).toList();
            if (!streams.stream().allMatch(OpenStream::isDone))
                continue;

            group.finish();
            var next = group.restarted();
            this.open.remove(group);
            this.open.add(next);
            next.generators().forEach(generator -> this.groups.put(generator, next));
            streams.forEach(OpenStream::restarted);
            restarted.add(new Command.Restarted(next.generators().stream().map(generator -> new Slot(generator, Scope.ROOT)).collect(Collectors.toSet()), group.endedBefore()));
        }
        return restarted;
    }

    void finishOver()
    {
        this.open.removeIf(group -> {
            boolean isOver = group.generators().stream().allMatch(generator -> this.streams.get(StreamKey.ofRoot(generator)).isClosed());
            if (isOver)
                group.finish();
            return isOver;
        });
    }

    /**
     * @return the group of a stream, if it's related to others
     */
    Optional<StreamGroup> of(StreamKey stream)
    {
        return stream.isRoot() ? Optional.ofNullable(this.groups.get(stream.generator())) : Optional.empty();
    }

    private StreamGroup of(RelatedItem item)
    {
        return this.groups.get(item.scope().generator());
    }

    /**
     * @return the item whose slot it is, if its stream is related to others
     */
    Optional<RelatedItem> itemOf(Slot slot)
    {
        return slot.scope() instanceof Scope.Item item && item.parent() instanceof Scope.Root && this.groups.containsKey(item.generator()) && !this.topology.isActivation(slot)
            ? this.streams.get(item).related()
            : Optional.empty()
        ;
    }

    /**
     * A step ran, and has a value.
     *
     * @param key the value, if it's the key of its item
     * @return how many windows keep it
     */
    int arrived(Slot slot, Object key)
    {
        return this.itemOf(slot).map(item -> this.of(item).arrived(item, slot.step(), key)).orElse(0);
    }

    void timed(OpenStream.Told told)
    {
        this.of(told.item()).timed(told.item(), told.time());
    }

    /**
     * Tells what follows for other streams from a slot of an item, however it ended.
     */
    void ended(Slot slot, Ending ending)
    {
        var item = this.itemOf(slot);
        if (item.isPresent())
        {
            if (ending == Ending.ABANDONED)
                this.of(item.get()).abandoned(item.get(), slot.step());
            else
                this.of(item.get()).passed(item.get(), slot.step());
            if (ending != Ending.COMPLETED && this.topology.stepOf(slot) instanceof Step.ItemTime)
                this.streams.tell(slot, item.get(), Optional.empty());
        }
        /* What accumulates it would only receive a part of it */
        else if (ending == Ending.ABANDONED)
            this.streams.get(StreamKey.of(slot)).abandon();
    }

    void closed(OpenItem item)
    {
        item.related().ifPresent(related -> this.of(related).closed(related));
    }

    /**
     * @param isSkipped whether the slot won't run, as something it requires was skipped. Otherwise, it has everything else
     * @return whether it has to wait for another stream, or for its turn
     */
    boolean mustWait(Slot slot, boolean isSkipped)
    {
        if (!this.topology.waitsForStreams(slot))
            return false;
        var item = this.itemOf(slot).orElseThrow();
        return this.of(item).mustWait(item, slot.step(), isSkipped);
    }

    /**
     * @return the values that a {@link Step.CombineWithin} reads
     */
    List<Slot> readBy(Slot slot)
    {
        var item = this.itemOf(slot).orElseThrow();
        return this.of(item).readBy(item, slot.step());
    }

    /**
     * @return whether nothing more is to be read of the stream for now: what it brings would only wait, in a window, or for a
     *         place in a stream made from its items
     */
    boolean isHeldBack(StreamKey stream)
    {
        return this.isBacklogged(stream) || this.of(stream).filter(group -> group.isHeldBack(stream.generator())).isPresent();
    }

    /**
     * @return whether enough items made from those of the stream already wait for a place in theirs
     */
    boolean isBacklogged(StreamKey stream)
    {
        if (!this.groups.containsKey(stream.generator()))
            return false;
        for (NodeId generator : this.topology.derivedFrom(stream.generator()))
        {
            if (this.streams.get(StreamKey.ofRoot(generator)).isBacklogged())
                return true;
        }
        return false;
    }
}
