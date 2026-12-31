package com.noleme.flow.impl.parallel.scheduler;

import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Watermarks;
import com.noleme.flow.Window;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.impl.pipeline.stream.IterableGenerator;
import com.noleme.flow.internal.compiler.Compiler;
import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Requirement;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.model.Unit;
import com.noleme.flow.internal.watch.Watch;
import com.noleme.flow.node.Node;
import com.noleme.flow.stream.StreamGenerator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Stream;

/**
 * The cases the scheduler design walks through, each fed with scripted events.
 */
class SchedulerTest
{
    /* Case 1, B7: an interruption in one branch of an item ends that branch only, and the item closes once */
    @Test
    void testInterruptionInOneBranchOfAnItem() throws Exception
    {
        var customers = Flow.from(() -> 10).name("customers");
        var rows = Flow.from(() -> List.of(1)).name("rows").stream(IterableGenerator::new).name("gen");
        var rejects = rows.interruptIf(_ -> true).name("a").pipe(i -> i).name("a-pipe").accumulate(List::copyOf).name("rejects");
        var sales = rows.interruptIf(_ -> false).name("b").join(customers, Integer::sum).name("join").accumulate(List::copyOf).name("sales");
        var script = new Script(rejects, sales);

        Assertions.assertEquals(Set.of(script.root("customers"), script.root("rows")), script.poll());
        script.complete(script.root("rows"));
        Assertions.assertEquals(Set.of(script.activation("gen", 0)), script.poll());
        script.activated(script.activation("gen", 0), Event.Yield.ITEM);
        Assertions.assertEquals(Set.of(script.member("a", 0), script.member("b", 0)), script.poll());

        Assertions.assertEquals(List.of(), script.interrupt(script.member("a", 0)));
        Assertions.assertEquals(Optional.of(Ending.BLOCKED), script.scheduler.ending(script.member("a-pipe", 0)));
        script.complete(script.member("b", 0));
        Assertions.assertEquals(Set.of(), script.poll());
        script.complete(script.root("customers"));
        Assertions.assertEquals(Set.of(script.member("join", 0)), script.poll());

        Assertions.assertEquals(List.of(script.itemClosed("gen", 0)), script.complete(script.member("join", 0)));
        Assertions.assertEquals(List.of(script.streamClosed("gen")), script.activated(script.poll(script.activation("gen", 1)), Event.Yield.END));
        Assertions.assertEquals(
            Set.of(new Command.Dispatch(script.root("rejects"), new Command.Reads.Items(1)), new Command.Dispatch(script.root("sales"), new Command.Reads.Items(1))),
            Set.copyOf(script.scheduler.poll(Integer.MAX_VALUE))
        );
        script.complete(script.root("rejects"));
        script.complete(script.root("sales"));
        Assertions.assertEquals(Scheduler.Status.FINISHED, script.scheduler.status());
    }

    /* Case 2, B5: a skip opens no item and leaves its index to the next activation, and an end closes the stream */
    @Test
    void testSkipAndEnd() throws Exception
    {
        var acc = Flow.from(() -> List.of(1)).name("source").stream(IterableGenerator::new).name("gen").pipe(i -> i).name("pipe").accumulate(List::copyOf).name("acc");
        var script = new Script(acc);

        script.complete(script.poll(script.root("source")));
        Assertions.assertEquals(List.of(), script.activated(script.poll(script.activation("gen", 0)), Event.Yield.SKIP));
        /* The same slot, dispatched again */
        script.activated(script.poll(script.activation("gen", 0)), Event.Yield.ITEM);
        Assertions.assertEquals(List.of(script.itemClosed("gen", 0)), script.complete(script.poll(script.member("pipe", 0))));
        Assertions.assertEquals(List.of(script.streamClosed("gen")), script.activated(script.poll(script.activation("gen", 1)), Event.Yield.END));

        Assertions.assertEquals(List.of(new Command.Dispatch(script.root("acc"), new Command.Reads.Items(1))), script.scheduler.poll(Integer.MAX_VALUE));
        script.complete(script.root("acc"));
        Assertions.assertEquals(Scheduler.Status.FINISHED, script.scheduler.status());
    }

    /* Case 3, B6: an empty stream closes at once, and its accumulator feeds a join */
    @Test
    void testEmptyStream() throws Exception
    {
        var other = Flow.from(() -> 1).name("other");
        var acc = Flow.from(() -> List.<Integer>of()).name("source").stream(IterableGenerator::new).name("gen").pipe(i -> i).name("pipe").accumulate(Collection::size).name("acc");
        var script = new Script(acc.join(other, Integer::sum).name("result"));

        Assertions.assertEquals(Set.of(script.root("source"), script.root("other")), script.poll());
        script.complete(script.root("source"));
        script.complete(script.root("other"));
        Assertions.assertEquals(List.of(script.streamClosed("gen")), script.activated(script.poll(script.activation("gen", 0)), Event.Yield.END));

        Assertions.assertEquals(List.of(new Command.Dispatch(script.root("acc"), new Command.Reads.Items(0))), script.scheduler.poll(Integer.MAX_VALUE));
        script.complete(script.root("acc"));
        script.complete(script.poll(script.root("result")));
        Assertions.assertEquals(Scheduler.Status.FINISHED, script.scheduler.status());
    }

    /* Case 4, B9: a generator whose input is interrupted never runs, and its accumulator receives nothing */
    @Test
    void testBlockedStream() throws Exception
    {
        var acc = Flow.from(() -> List.of(1)).name("source").interruptIf(_ -> true).name("cut")
            .stream(IterableGenerator::new).name("gen")
            .pipe(i -> i).name("pipe")
            .accumulate(List::copyOf).name("acc")
        ;
        var script = new Script(acc);

        script.complete(script.poll(script.root("source")));
        Assertions.assertEquals(List.of(script.streamClosed("gen")), script.interrupt(script.poll(script.root("cut"))));

        Assertions.assertEquals(List.of(new Command.Dispatch(script.root("acc"), new Command.Reads.Items(0))), script.scheduler.poll(Integer.MAX_VALUE));
        script.complete(script.root("acc"));
        Assertions.assertEquals(Scheduler.Status.FINISHED, script.scheduler.status());
    }

    /* Case 5: items open while the single value they join is computed, and wait for it */
    @Test
    void testStreamJoinedToASingleValueThatCompletesLate() throws Exception
    {
        var script = joinedToFactor();

        script.complete(script.root("source"));
        script.activated(script.poll(script.activation("gen", 0)), Event.Yield.ITEM);
        script.activated(script.poll(script.activation("gen", 1)), Event.Yield.ITEM);
        Assertions.assertEquals(Set.of(), script.poll());

        script.complete(script.root("factor"));
        Assertions.assertEquals(Set.of(script.member("join", 0), script.member("join", 1)), script.poll());
        script.complete(script.member("join", 0));
        script.complete(script.member("join", 1));
        Assertions.assertEquals(Set.of(script.member("pipe", 0), script.member("pipe", 1)), script.poll());
        script.complete(script.member("pipe", 0));
        script.complete(script.member("pipe", 1));
        script.activated(script.poll(script.activation("gen", 2)), Event.Yield.ITEM);
        /* Opened after the value completed */
        Assertions.assertEquals(Set.of(script.member("join", 2), script.activation("gen", 3)), script.poll());
        Assertions.assertEquals(List.of(), script.activated(script.activation("gen", 3), Event.Yield.END));
        script.complete(script.member("join", 2));
        Assertions.assertEquals(List.of(script.itemClosed("gen", 2), script.streamClosed("gen")), script.complete(script.poll(script.member("pipe", 2))));

        script.complete(script.poll(script.root("acc")));
        Assertions.assertEquals(Scheduler.Status.FINISHED, script.scheduler.status());
    }

    /* Case 5, interrupted: the open items' joins are blocked, later items are blocked as they open, and every item closes */
    @Test
    void testStreamJoinedToASingleValueThatIsInterrupted() throws Exception
    {
        var script = joinedToFactor();

        script.complete(script.root("source"));
        script.activated(script.poll(script.activation("gen", 0)), Event.Yield.ITEM);
        script.activated(script.poll(script.activation("gen", 1)), Event.Yield.ITEM);

        Assertions.assertEquals(List.of(script.itemClosed("gen", 0), script.itemClosed("gen", 1)), script.interrupt(script.root("factor")));
        Assertions.assertEquals(List.of(script.itemClosed("gen", 2)), script.activated(script.poll(script.activation("gen", 2)), Event.Yield.ITEM));
        Assertions.assertEquals(List.of(script.streamClosed("gen")), script.activated(script.poll(script.activation("gen", 3)), Event.Yield.END));

        Assertions.assertEquals(List.of(new Command.Dispatch(script.root("acc"), new Command.Reads.Items(3))), script.scheduler.poll(Integer.MAX_VALUE));
        script.complete(script.root("acc"));
        Assertions.assertEquals(Scheduler.Status.FINISHED, script.scheduler.status());
    }

    /* Case 8: with a parallelism of 1, items run one after another */
    @Test
    void testMaxParallelismOfOne() throws Exception
    {
        var acc = Flow.from(() -> List.of(1)).name("source").stream(IterableGenerator::new).name("gen").pipe(i -> i).name("pipe").accumulate(List::copyOf).name("acc");
        var script = new Script(acc);

        script.complete(script.poll(script.root("source")));
        script.activated(script.poll(script.activation("gen", 0)), Event.Yield.ITEM);
        Assertions.assertEquals(Set.of(script.member("pipe", 0)), script.poll());
        script.complete(script.member("pipe", 0));
        Assertions.assertEquals(Set.of(script.activation("gen", 1)), script.poll());
    }

    /* Case 8: with a parallelism of 4, up to 4 items are open, or 3 and an activation */
    @Test
    void testMaxParallelismOfFour() throws Exception
    {
        var acc = Flow.from(() -> List.of(1)).name("source").stream(IterableGenerator::new).setMaxParallelism(4).name("gen").pipe(i -> i).name("pipe").accumulate(List::copyOf).name("acc");
        var script = new Script(acc);

        script.complete(script.poll(script.root("source")));
        script.poll(script.activation("gen", 0));
        for (int k = 0; k < 3; k++)
        {
            script.activated(script.activation("gen", k), Event.Yield.ITEM);
            Assertions.assertEquals(Set.of(script.member("pipe", k), script.activation("gen", k + 1)), script.poll());
        }
        script.activated(script.activation("gen", 3), Event.Yield.ITEM);
        Assertions.assertEquals(Set.of(script.member("pipe", 3)), script.poll());

        script.complete(script.member("pipe", 1));
        Assertions.assertEquals(Set.of(script.activation("gen", 4)), script.poll());
    }

    /* The items that wait for a busy lane don't take the places of the others */
    @Test
    void testABusyLaneLeavesPlacesToTheOthers() throws Exception
    {
        var script = new Script(lanes(2));

        script.poll(script.activation("gen", 0));
        script.activated(script.activation("gen", 0), "a");
        Assertions.assertEquals(Set.of(script.member("pipe", 0), script.activation("gen", 1)), script.poll());
        for (int k = 1; k <= 5; k++)
        {
            script.activated(script.activation("gen", k), "a");
            Assertions.assertEquals(Set.of(script.activation("gen", k + 1)), script.poll());
        }
        script.activated(script.activation("gen", 6), "b");
        Assertions.assertEquals(Set.of(script.member("pipe", 6)), script.poll());

        /* Both places are taken: the next item of the lane goes first, then the generator */
        script.complete(script.member("pipe", 0));
        Assertions.assertEquals(Set.of(script.member("pipe", 1)), script.poll());
        script.complete(script.member("pipe", 6));
        Assertions.assertEquals(Set.of(script.activation("gen", 7)), script.poll());
    }

    @Test
    void testAnItemWithoutALaneNeverWaits() throws Exception
    {
        var script = new Script(lanes(3));

        script.poll(script.activation("gen", 0));
        script.activated(script.activation("gen", 0), Event.Yield.ITEM);
        script.poll();
        script.activated(script.activation("gen", 1), Event.Yield.ITEM);
        Assertions.assertEquals(Set.of(script.member("pipe", 1), script.activation("gen", 2)), script.poll());
    }

    /* An item that is blocked frees its lane as any other */
    @Test
    void testAnInterruptedItemFreesItsLane() throws Exception
    {
        var script = new Script(lanes(2));

        script.poll(script.activation("gen", 0));
        script.activated(script.activation("gen", 0), "a");
        script.poll();
        script.activated(script.activation("gen", 1), "a");
        script.poll();
        script.interrupt(script.member("pipe", 0));
        Assertions.assertEquals(Set.of(script.member("pipe", 1)), script.poll());
    }

    /* The generator isn't called any more once too many items wait, although the stream has a place */
    @Test
    void testItemsWaitingForTheirLaneAreBounded() throws Exception
    {
        int most = 2 * OpenStream.WAITING_PER_PLACE;
        var script = new Script(lanes(2));

        script.poll(script.activation("gen", 0));
        script.activated(script.activation("gen", 0), "a");
        script.poll();
        for (int k = 1; k < most; k++)
        {
            script.activated(script.activation("gen", k), "a");
            Assertions.assertEquals(Set.of(script.activation("gen", k + 1)), script.poll());
        }
        script.activated(script.activation("gen", most), "a");
        Assertions.assertEquals(Set.of(), script.poll());

        script.complete(script.member("pipe", 0));
        Assertions.assertEquals(Set.of(script.member("pipe", 1), script.activation("gen", most + 1)), script.poll());
    }

    private static Node lanes(int parallelism)
    {
        return Flow.stream(() -> Next::<Integer>end).setMaxParallelism(parallelism, i -> i).name("gen").pipe(i -> i).name("pipe");
    }

    /* Case 8: the caller's capacity bounds what goes out, oldest first */
    @Test
    void testCapacity() throws Exception
    {
        var script = new Script(Flow.from(() -> 1).name("a"), Flow.from(() -> 2).name("b"), Flow.from(() -> 3).name("c"), Flow.from(() -> 4).name("d"));

        Assertions.assertEquals(List.of(script.root("a"), script.root("b")), slots(script.scheduler.poll(2)));
        Assertions.assertEquals(List.of(), script.scheduler.poll(0));
        Assertions.assertEquals(List.of(script.root("c")), slots(script.scheduler.poll(1)));
        Assertions.assertEquals(List.of(script.root("d")), slots(script.scheduler.poll(Integer.MAX_VALUE)));
    }

    /* C1: an item with no slots closes at once, and the stream goes on, then closes, exactly once */
    @Test
    void testGeneratorFeedingAnAccumulatorDirectly() throws Exception
    {
        var acc = Flow.from(() -> List.of(1)).name("source").stream(IterableGenerator::new).setMaxParallelism(4).name("gen").accumulate(List::copyOf).name("acc");
        var script = new Script(acc);

        script.complete(script.poll(script.root("source")));
        Assertions.assertEquals(List.of(script.itemClosed("gen", 0)), script.activated(script.poll(script.activation("gen", 0)), Event.Yield.ITEM));
        Assertions.assertEquals(List.of(script.itemClosed("gen", 1)), script.activated(script.poll(script.activation("gen", 1)), Event.Yield.ITEM));
        Assertions.assertEquals(List.of(script.streamClosed("gen")), script.activated(script.poll(script.activation("gen", 2)), Event.Yield.END));

        Assertions.assertEquals(List.of(new Command.Dispatch(script.root("acc"), new Command.Reads.Items(2))), script.scheduler.poll(Integer.MAX_VALUE));
        script.complete(script.root("acc"));
        Assertions.assertEquals(Scheduler.Status.FINISHED, script.scheduler.status());
    }

    /* C2: a join whose inputs are both interrupted, or blocked, is blocked once, and so is a step that waits for it */
    @Test
    void testBlockedThroughTwoInputs() throws Exception
    {
        var top = Flow.from(() -> 1).name("top");
        var join = top.pipe(i -> i + 1).name("left").join(top.pipe(i -> i * 2).name("right"), Integer::sum).name("join");
        var both = Flow.from(() -> 1).name("x").join(Flow.from(() -> 2).name("y"), Integer::sum).name("both");
        var audit = Flow.from(() -> 0).name("audit").waitFor(join).name("audit-wait");
        var script = new Script(join, both, audit);

        Assertions.assertEquals(Set.of(script.root("top"), script.root("x"), script.root("y"), script.root("audit")), script.poll());
        script.complete(script.root("audit"));
        script.interrupt(script.root("top"));
        Assertions.assertEquals(Optional.of(Ending.BLOCKED), script.scheduler.ending(script.root("join")));
        Assertions.assertEquals(Optional.of(Ending.BLOCKED), script.scheduler.ending(script.root("audit-wait")));
        script.interrupt(script.root("x"));
        script.interrupt(script.root("y"));
        Assertions.assertEquals(Optional.of(Ending.BLOCKED), script.scheduler.ending(script.root("both")));

        Assertions.assertEquals(Set.of(), script.poll());
        Assertions.assertEquals(Scheduler.Status.FINISHED, script.scheduler.status());
    }

    /* M1: a step that waits for a stream's accumulator, outside of a stream or in another stream's items, runs once it completed */
    @Test
    void testWaitingForAnAccumulator() throws Exception
    {
        var first = Flow.from(() -> List.of(1)).name("source-1").stream(IterableGenerator::new).name("gen-1").pipe(i -> i).name("pipe-1");
        var acc = first.accumulate(List::copyOf).name("acc-1");
        var second = Flow.from(() -> List.of(2)).name("source-2").stream(IterableGenerator::new).name("gen-2").waitFor(acc).name("pipe-2");
        var audit = Flow.from(() -> 0).name("audit").waitFor(acc).name("audit-wait");
        var acc2 = second.accumulate(List::copyOf).name("acc-2");
        var script = new Script(acc, audit, acc2);

        Assertions.assertEquals(Set.of(script.root("source-1"), script.root("source-2"), script.root("audit")), script.poll());
        script.complete(script.root("source-1"));
        script.complete(script.root("source-2"));
        script.complete(script.root("audit"));
        Assertions.assertEquals(Set.of(script.activation("gen-1", 0), script.activation("gen-2", 0)), script.poll());
        script.activated(script.activation("gen-2", 0), Event.Yield.ITEM);
        script.activated(script.activation("gen-1", 0), Event.Yield.ITEM);
        Assertions.assertEquals(Set.of(script.member("pipe-1", "gen-1", 0)), script.poll());

        Assertions.assertEquals(List.of(script.itemClosed("gen-1", 0)), script.complete(script.member("pipe-1", "gen-1", 0)));
        Assertions.assertEquals(List.of(script.streamClosed("gen-1")), script.activated(script.poll(script.activation("gen-1", 1)), Event.Yield.END));
        Assertions.assertEquals(Set.of(script.root("acc-1")), script.poll());
        script.complete(script.root("acc-1"));
        Assertions.assertEquals(Set.of(script.root("audit-wait"), script.member("pipe-2", "gen-2", 0)), script.poll());
    }

    @Test
    void testEventsThatContradictTheFlow() throws Exception
    {
        var acc = Flow.from(() -> List.of(1)).name("source").stream(IterableGenerator::new).name("gen").accumulate(List::copyOf).name("acc");
        var script = new Script(acc);

        Assertions.assertThrows(IllegalStateException.class, () -> script.complete(script.root("acc")));
        Assertions.assertThrows(IllegalStateException.class, () -> script.activated(script.poll(script.root("source")), Event.Yield.ITEM));

        var fresh = new Script(acc);
        fresh.complete(fresh.poll(fresh.root("source")));
        Assertions.assertThrows(IllegalStateException.class, () -> fresh.complete(fresh.poll(fresh.activation("gen", 0))));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new Event.Ended(fresh.root("source"), Ending.BLOCKED));
    }

    /* 4b: an item stays open, and counts against its stream's cap, until the stream it starts closed and its accumulator ran */
    @Test
    void testItemOutlivesTheStreamItStarts() throws Exception
    {
        var acc = Flow.from(() -> List.of(List.of(1))).name("source").stream(IterableGenerator::new).name("gen")
            .stream(IterableGenerator::new).name("inner")
            .accumulate(List::copyOf).name("inner-acc")
            .accumulate(List::copyOf).name("acc")
        ;
        var script = new Script(acc);
        var outer = item(script.id("gen"), 0);
        var inner = script.id("inner");

        script.complete(script.poll(script.root("source")));
        script.activated(script.poll(script.activation("gen", 0)), Event.Yield.ITEM);
        Assertions.assertEquals(
            List.of(new Command.ItemClosed(new Scope.Item(outer, inner, 0))),
            script.activated(script.poll(new Slot(inner, new Scope.Item(outer, inner, 0))), Event.Yield.ITEM)
        );
        Assertions.assertEquals(
            List.of(new Command.StreamClosed(inner, outer)),
            script.activated(script.poll(new Slot(inner, new Scope.Item(outer, inner, 1))), Event.Yield.END)
        );

        /* The outer item is still open: its stream doesn't activate again until its accumulator ran */
        var innerAcc = script.poll(new Slot(script.id("inner-acc"), outer));
        Assertions.assertEquals(List.of(script.itemClosed("gen", 0)), script.complete(innerAcc));
        Assertions.assertEquals(List.of(script.streamClosed("gen")), script.activated(script.poll(script.activation("gen", 1)), Event.Yield.END));
        Assertions.assertEquals(List.of(new Command.Dispatch(script.root("acc"), new Command.Reads.Items(1))), script.scheduler.poll(Integer.MAX_VALUE));
        script.complete(script.root("acc"));
        Assertions.assertEquals(Scheduler.Status.FINISHED, script.scheduler.status());
    }

    /* What an item or a stream holds is closed before they are: the item keeps its place, and the accumulator waits */
    @Test
    void testWhatIsHeldClosesFirst() throws Exception
    {
        var script = new Script(_ -> true, Flow.stream(() -> Next::<Integer>end).name("gen").setMaxParallelism(1).pipe(i -> i).name("pipe").accumulate().name("acc"));

        script.activated(script.poll(script.activation("gen", 0)), Event.Yield.ITEM);
        var item = script.activation("gen", 0);
        Assertions.assertEquals(List.of(new Command.Close(item)), script.complete(script.poll(script.member("pipe", 0))));
        Assertions.assertEquals(Set.of(), script.poll());
        Assertions.assertEquals(Scheduler.Status.RUNNING, script.scheduler.status());

        Assertions.assertEquals(List.of(script.itemClosed("gen", 0)), script.scheduler.apply(new Event.Closed(item)));
        Assertions.assertEquals(List.of(new Command.Close(script.root("gen"))), script.activated(script.poll(script.activation("gen", 1)), Event.Yield.END));
        Assertions.assertEquals(Set.of(), script.poll());

        Assertions.assertEquals(List.of(script.streamClosed("gen")), script.scheduler.apply(new Event.Closed(script.root("gen"))));
        script.complete(script.poll(script.root("acc")));
        Assertions.assertEquals(Scheduler.Status.FINISHED, script.scheduler.status());
    }

    /* A step waits on an input nothing produces: the run reports a stall instead of waiting forever */
    /* An accumulator that takes items one by one gets those that are over in a row, one batch at a time, and the rest at the end */
    @Test
    void testBatches() throws Exception
    {
        var adding = new Adding(3, "acc");
        adding.opens(0, 1, 2);

        /* The first one isn't over */
        adding.over(1, 2);
        Assertions.assertEquals(Optional.empty(), adding.batch("acc"));
        adding.over(0);
        Assertions.assertEquals(Optional.of(new Command.Reads.Batch(0, 3, false)), adding.batch("acc"));

        /* One at a time, whatever is over meanwhile */
        adding.opens(3, 4);
        adding.over(3, 4);
        Assertions.assertEquals(Optional.of(new Command.Reads.Batch(0, 3, false)), adding.batch("acc"));
        adding.added("acc");
        Assertions.assertEquals(Optional.of(new Command.Reads.Batch(3, 5, false)), adding.batch("acc"));

        /* The stream closes once that is added */
        adding.opens(5);
        adding.over(5);
        Assertions.assertEquals(List.of(), adding.script.activated(adding.take(adding.script.activation("gen", 6)), Event.Yield.END));
        Assertions.assertEquals(List.of(adding.script.streamClosed("gen")), adding.added("acc"));
        Assertions.assertEquals(Optional.of(new Command.Reads.Batch(5, 6, true)), adding.batch("acc"));
        adding.script.complete(adding.script.root("acc"));
        Assertions.assertEquals(Scheduler.Status.FINISHED, adding.script.scheduler.status());
    }

    /* A stream isn't read much further than what is added, and goes on once it is */
    @Test
    void testAnAccumulatorBehindHoldsItsStreamBack() throws Exception
    {
        var adding = new Adding(1, "acc");
        for (int i = 0; i < 5; i++)
        {
            Assertions.assertTrue(adding.isReading(i), "item " + i + " isn't read");
            adding.opens(i);
            adding.over(i);
        }
        Assertions.assertEquals(Optional.of(new Command.Reads.Batch(0, 2, false)), adding.batch("acc"));
        Assertions.assertFalse(adding.isReading(5), "3 items wait: a batch, and as many as run at once");

        adding.added("acc");
        Assertions.assertEquals(Optional.of(new Command.Reads.Batch(2, 5, false)), adding.batch("acc"));
        Assertions.assertTrue(adding.isReading(5));
    }

    /* Those behind an item that isn't over hold nothing back: it may wait for another stream, which may wait for this one */
    @Test
    void testAnItemThatIsNotOverHoldsNothingBack() throws Exception
    {
        var adding = new Adding(2, "acc");
        adding.opens(0);
        for (int i = 1; i < 50; i++)
        {
            adding.opens(i);
            adding.over(i);
        }
        Assertions.assertTrue(adding.isReading(50));
        Assertions.assertEquals(Optional.empty(), adding.batch("acc"));

        /* Then no more at once than may wait, and nothing is read before the rest is given */
        adding.opens(50);
        adding.over(0, 50);
        Assertions.assertEquals(Optional.of(new Command.Reads.Batch(0, 4, false)), adding.batch("acc"));
        Assertions.assertFalse(adding.isReading(51));
        for (int given = 4; given < 48; given += 4)
        {
            adding.added("acc");
            Assertions.assertEquals(Optional.of(new Command.Reads.Batch(given, given + 4, false)), adding.batch("acc"));
        }
        adding.added("acc");
        Assertions.assertEquals(Optional.of(new Command.Reads.Batch(48, 51, false)), adding.batch("acc"));
        Assertions.assertTrue(adding.isReading(51));
    }

    /* Each accumulator goes at its own pace, and the slowest one holds the stream back */
    @Test
    void testAccumulatorsAtTheirOwnPace() throws Exception
    {
        var adding = new Adding(1, "slow", "fast");
        for (int i = 0; i < 5; i++)
        {
            adding.opens(i);
            adding.over(i);
            if (adding.batch("fast").isPresent())
                adding.added("fast");
        }
        Assertions.assertEquals(Optional.of(new Command.Reads.Batch(0, 2, false)), adding.batch("slow"));
        Assertions.assertFalse(adding.isReading(5));

        adding.added("slow");
        Assertions.assertTrue(adding.isReading(5));
    }

    @Test
    void testStallIsReported()
    {
        var step = new NodeId("step", Optional.of("step"), "step");
        var ghost = new NodeId("ghost", Optional.of("ghost"), "ghost");
        var flow = new CompiledFlow(
            Map.of(step, new Step.Transform(step, i -> i, ghost)),
            List.of(new Unit.Single(step)),
            Map.of(step, List.of(new Requirement.SameScope(ghost))),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of(),
            Map.of()
        );
        var scheduler = new Scheduler(flow, InstantSource.system(), _ -> false, Watch.NONE);

        scheduler.start();

        Assertions.assertEquals(List.of(), scheduler.poll(Integer.MAX_VALUE));
        Assertions.assertEquals(Scheduler.Status.STALLED, scheduler.status());
        var report = scheduler.stall().orElseThrow();
        Assertions.assertTrue(report.contains("waits for 1 of [SameScope[step=ghost"), report);
    }

    /* A ready activation never runs once its stream is stopped, and the control stream, which only served it, closes with it */
    @Test
    void testASignalWithdrawsAReadyActivation() throws Exception
    {
        var script = signalled(Flow.stream(() -> Next::<Integer>end));

        Assertions.assertEquals(Set.of(script.activation("gen", 0), script.activation("control", 0)), script.poll());
        script.activated(script.activation("control", 0), Event.Yield.ITEM);
        script.activated(script.activation("gen", 0), Event.Yield.ITEM);
        Assertions.assertEquals(List.of(script.member("halt", "control", 0), script.member("pipe", 0)), slots(script.scheduler.poll(2)));

        Assertions.assertEquals(List.of(script.itemClosed("control", 0)), script.complete(script.member("halt", "control", 0)));
        Assertions.assertEquals(
            List.of(script.itemClosed("gen", 0), script.streamClosed("gen"), script.streamClosed("control")),
            script.complete(script.member("pipe", 0))
        );
        Assertions.assertEquals(List.of(new Command.Dispatch(script.root("acc"), new Command.Reads.Items(1))), script.scheduler.poll(Integer.MAX_VALUE));
        script.complete(script.root("acc"));
        Assertions.assertEquals(Scheduler.Status.FINISHED, script.scheduler.status());
    }

    /* The generator was already called: the item it yields runs, and is the last one */
    @Test
    void testAnActivationInFlightOutlivesTheSignal() throws Exception
    {
        var script = signalled(Flow.stream(() -> Next::<Integer>end));
        script.poll();
        script.activated(script.activation("control", 0), Event.Yield.ITEM);
        script.activated(script.activation("gen", 0), Event.Yield.ITEM);
        script.poll();

        script.complete(script.member("halt", "control", 0));
        Assertions.assertEquals(List.of(script.itemClosed("gen", 0)), script.complete(script.member("pipe", 0)));
        Assertions.assertEquals(Set.of(script.activation("control", 1)), script.poll());
        script.activated(script.activation("gen", 1), Event.Yield.ITEM);
        Assertions.assertEquals(List.of(script.itemClosed("gen", 1), script.streamClosed("gen")), script.complete(script.poll(script.member("pipe", 1))));

        /* The control stream's own activation is in flight too: it goes on, and so does its item */
        Assertions.assertEquals(List.of(new Command.Dispatch(script.root("acc"), new Command.Reads.Items(2))), script.scheduler.poll(Integer.MAX_VALUE));
        script.complete(script.root("acc"));
        script.activated(script.activation("control", 1), Event.Yield.ITEM);
        Assertions.assertEquals(
            List.of(script.itemClosed("control", 1), script.streamClosed("control")),
            script.interrupt(script.poll(script.member("halt", "control", 1)))
        );
        Assertions.assertEquals(Scheduler.Status.FINISHED, script.scheduler.status());
    }

    /* A stream still waiting for its input never starts, and its accumulator receives nothing */
    @Test
    void testASignalBeforeTheStreamStarts() throws Exception
    {
        var script = signalled(Flow.from(() -> 1).name("source").stream(_ -> Next::<Integer>end));
        Assertions.assertEquals(Set.of(script.root("source"), script.activation("control", 0)), script.poll());
        script.activated(script.activation("control", 0), Event.Yield.ITEM);

        Assertions.assertEquals(
            List.of(script.itemClosed("control", 0), script.streamClosed("gen"), script.streamClosed("control")),
            script.complete(script.poll(script.member("halt", "control", 0)))
        );
        script.complete(script.root("source"));
        Assertions.assertEquals(List.of(new Command.Dispatch(script.root("acc"), new Command.Reads.Items(0))), script.scheduler.poll(Integer.MAX_VALUE));
        script.complete(script.root("acc"));
        Assertions.assertEquals(Scheduler.Status.FINISHED, script.scheduler.status());
    }

    /* Whichever comes first: the item that ends the stream, or the call that says to start over */
    @Test
    void testAStreamThatWasEndedDoesntStartOver() throws Exception
    {
        for (boolean isEndedFirst : List.of(true, false))
        {
            var gen = Flow.stream(() -> Next::<Integer>end).setMaxParallelism(2).name("gen");
            gen.until(gen, _ -> true);
            ((FlowOut<?>) gen.getSignals().getFirst()).name("halt");
            var script = new Script(gen);
            script.activated(script.poll(script.activation("gen", 0)), Event.Yield.ITEM);
            Assertions.assertEquals(Set.of(script.member("halt", 0), script.activation("gen", 1)), script.poll());

            if (isEndedFirst)
            {
                Assertions.assertEquals(List.of(script.itemClosed("gen", 0)), script.complete(script.member("halt", 0)));
                Assertions.assertEquals(List.of(script.streamClosed("gen")), script.activated(script.activation("gen", 1), Event.Yield.RESTART));
            }
            else {
                Assertions.assertEquals(List.of(), script.activated(script.activation("gen", 1), Event.Yield.RESTART));
                Assertions.assertEquals(List.of(script.itemClosed("gen", 0), script.streamClosed("gen")), script.complete(script.member("halt", 0)));
            }
            Assertions.assertEquals(Scheduler.Status.FINISHED, script.scheduler.status());
        }
    }

    /* The open items of a stream that generates nothing more may still read the other one's latest value */
    @Test
    void testASideOnlyStreamGoesOnUntilTheStreamItServesCloses() throws Exception
    {
        var status = Flow.stream(() -> Next::<Integer>end).name("status");
        var acc = Flow.stream(() -> Next::<Integer>end).setMaxParallelism(2).name("gen")
            .join(Window.soFar(status), (i, _) -> i).name("join")
            .accumulate(List::copyOf).name("acc")
        ;
        var script = new Script(acc);
        script.poll();
        script.activated(script.activation("gen", 0), Event.Yield.ITEM);
        Assertions.assertEquals(Set.of(script.member("join", 0), script.activation("gen", 1)), script.poll());
        script.activated(script.activation("gen", 1), Event.Yield.END);

        Assertions.assertEquals(List.of(script.itemClosed("status", 0)), script.activated(script.activation("status", 0), Event.Yield.ITEM));
        Assertions.assertEquals(Set.of(script.activation("status", 1)), script.poll());
        Assertions.assertEquals(List.of(script.itemClosed("gen", 0), script.streamClosed("gen")), script.complete(script.member("join", 0)));
        Assertions.assertEquals(List.of(script.streamClosed("status")), script.activated(script.activation("status", 1), Event.Yield.SKIP));
    }

    /**
     * A stream named "gen", two items at a time, that a step named "halt" of the stream named "control" ends.
     */
    private static Script signalled(StreamGenerator<?, Integer> gen) throws Exception
    {
        var control = Flow.stream(() -> Next::<Integer>end).name("control");
        var acc = gen.setMaxParallelism(2).until(control, _ -> true).name("gen").pipe(i -> i).name("pipe").accumulate(List::copyOf).name("acc");
        ((FlowOut<?>) gen.getSignals().getFirst()).name("halt");
        return new Script(acc);
    }

    /* What is late depends on the items before: no step sees a time before theirs are known, or never will be */
    @Test
    void testTimesAreToldInGenerationOrder() throws Exception
    {
        var other = Flow.stream(() -> new IterableGenerator<>(List.of(1))).name("other").timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO)).name("other-time");
        var sink = Flow.stream(() -> new IterableGenerator<>(List.of(1, 2, 3))).setMaxParallelism(3).name("gen")
            .pipe(i -> i).name("pipe")
            .timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO)).name("time")
            .waitFor(Window.within(Duration.ZERO, other)).name("wait")
            .sink(_ -> {}).name("sink")
        ;
        var script = new Script(sink);
        script.poll();
        script.activated(script.activation("other", 0), Event.Yield.END);
        for (int i = 0; i < 3; i++)
        {
            script.activated(script.activation("gen", i), Event.Yield.ITEM);
            script.poll();
        }
        script.complete(script.member("pipe", 1));
        script.complete(script.member("pipe", 2));
        script.poll();

        script.scheduler.apply(new Event.Timed(script.member("time", 2), Instant.ofEpochSecond(3)));
        script.scheduler.apply(new Event.Timed(script.member("time", 1), Instant.ofEpochSecond(2)));
        Assertions.assertEquals(Set.of(), script.poll());

        script.interrupt(script.member("pipe", 0));
        Assertions.assertEquals(Set.of(script.member("wait", 1), script.member("wait", 2), script.activation("gen", 3)), script.poll());
    }

    /* An item that only waits for another stream makes room for the next one, and goes on once there is room for it */
    @Test
    void testAnItemThatWaitsGivesUpItsPlace() throws Exception
    {
        var other = Flow.stream(() -> new IterableGenerator<>(List.of(1))).name("other").timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO)).name("other-time");
        var sink = Flow.stream(() -> new IterableGenerator<>(List.of(1, 2))).name("gen")
            .timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO)).name("time")
            .waitFor(Window.within(Duration.ofSeconds(1), other)).name("wait")
            .sink(_ -> {}).name("sink")
        ;
        var script = new Script(sink);
        script.poll();
        script.activated(script.activation("other", 0), Event.Yield.ITEM);
        script.poll(script.member("other-time", "other", 0));
        script.scheduler.apply(new Event.Timed(script.member("other-time", "other", 0), Instant.ofEpochSecond(1)));
        script.poll(script.activation("other", 1));
        script.activated(script.activation("gen", 0), Event.Yield.ITEM);
        script.poll(script.member("time", 0));
        script.scheduler.apply(new Event.Timed(script.member("time", 0), Instant.ofEpochSecond(1)));
        script.poll(script.activation("gen", 1));

        /* The wait is over, but the generator runs, and counts as an item */
        script.activated(script.activation("other", 1), Event.Yield.END);
        Assertions.assertEquals(Set.of(), script.poll());

        script.activated(script.activation("gen", 1), Event.Yield.SKIP);
        script.poll(script.member("wait", 0));
        script.complete(script.member("wait", 0));
        script.poll(script.member("sink", 0));
        script.complete(script.member("sink", 0));
        script.poll(script.activation("gen", 1));
    }

    private static Script joinedToFactor() throws Exception
    {
        var factor = Flow.from(() -> 10).name("factor");
        var acc = Flow.from(() -> List.of(1)).name("source").stream(IterableGenerator::new).setMaxParallelism(2).name("gen")
            .join(factor, (i, f) -> i * f).name("join")
            .pipe(i -> i).name("pipe")
            .accumulate(List::copyOf).name("acc")
        ;
        var script = new Script(acc);
        Assertions.assertEquals(Set.of(script.root("factor"), script.root("source")), script.poll());
        return script;
    }

    private static List<Slot> slots(List<Command.Dispatch> dispatches)
    {
        return dispatches.stream().map(Command.Dispatch::slot).toList();
    }

    private static Scope.Item item(NodeId generator, long index)
    {
        return new Scope.Item(Scope.ROOT, generator, index);
    }

    /**
     * A stream whose items run a single step, and are added up in batches of 2. What it dispatches is in flight until told
     * otherwise.
     */
    private static final class Adding
    {
        final Script script;
        private final Map<Slot, Command.Reads> inFlight = new HashMap<>();

        Adding(int maxParallelism, String... accumulators) throws Exception
        {
            var numbers = Flow.stream(() -> new IterableGenerator<>(List.of(1))).setMaxParallelism(maxParallelism).name("gen").pipe(i -> i).name("pipe");
            this.script = new Script(2, _ -> false, Stream.of(accumulators).map(name -> numbers.accumulate(() -> 0, Integer::sum).name(name)).toArray(Node[]::new));
            this.poll();
        }

        private void poll()
        {
            for (var dispatch : this.script.scheduler.poll(Integer.MAX_VALUE))
                Assertions.assertNull(this.inFlight.put(dispatch.slot(), dispatch.reads()), dispatch + " is in flight already");
        }

        Slot take(Slot slot)
        {
            Assertions.assertNotNull(this.inFlight.remove(slot), slot + " isn't in flight");
            return slot;
        }

        boolean isReading(long index)
        {
            return this.inFlight.containsKey(this.script.activation("gen", index));
        }

        void opens(long... indices)
        {
            for (long index : indices)
            {
                this.script.activated(this.take(this.script.activation("gen", index)), Event.Yield.ITEM);
                this.poll();
            }
        }

        void over(long... indices)
        {
            for (long index : indices)
            {
                Assertions.assertEquals(List.of(this.script.itemClosed("gen", index)), this.script.complete(this.take(this.script.member("pipe", index))));
                this.poll();
            }
        }

        Optional<Command.Reads> batch(String accumulator)
        {
            return Optional.ofNullable(this.inFlight.get(this.script.root(accumulator)));
        }

        List<Command> added(String accumulator)
        {
            var commands = this.script.scheduler.apply(new Event.Folded(this.take(this.script.root(accumulator))));
            this.poll();
            return commands;
        }
    }

    /**
     * A compiled flow and its scheduler, driven by step names. Every step of the flow has a distinct name.
     */
    private static final class Script
    {
        final CompiledFlow flow;
        final Scheduler scheduler;

        Script(Node... nodes) throws Exception
        {
            this(_ -> false, nodes);
        }

        Script(Predicate<Slot> holds, Node... nodes) throws Exception
        {
            this(16, holds, nodes);
        }

        /**
         * @param batch how many items make it worth running an accumulator that takes them one by one
         */
        Script(int batch, Predicate<Slot> holds, Node... nodes) throws Exception
        {
            this.flow = Compiler.compile(List.of(nodes));
            this.scheduler = new Scheduler(this.flow, InstantSource.system(), holds, Watch.NONE, batch);
            this.scheduler.start();
        }

        NodeId id(String name)
        {
            return this.flow.steps().keySet().stream()
                .filter(id -> id.name().filter(name::equals).isPresent())
                .findFirst()
                .orElseThrow()
            ;
        }

        Slot root(String name)
        {
            return new Slot(this.id(name), Scope.ROOT);
        }

        Slot activation(String generator, long index)
        {
            return new Slot(this.id(generator), item(this.id(generator), index));
        }

        /* A slot of an item of the stream named "gen" */
        Slot member(String name, long index)
        {
            return this.member(name, "gen", index);
        }

        Slot member(String name, String generator, long index)
        {
            return new Slot(this.id(name), item(this.id(generator), index));
        }

        Command itemClosed(String generator, long index)
        {
            return new Command.ItemClosed(item(this.id(generator), index));
        }

        Command streamClosed(String generator)
        {
            return new Command.StreamClosed(this.id(generator), Scope.ROOT);
        }

        Set<Slot> poll()
        {
            return Set.copyOf(this.scheduler.poll(Integer.MAX_VALUE).stream().map(Command.Dispatch::slot).toList());
        }

        /* Pulls exactly that slot */
        Slot poll(Slot expected)
        {
            Assertions.assertEquals(Set.of(expected), this.poll());
            return expected;
        }

        List<Command> complete(Slot slot)
        {
            return this.scheduler.apply(new Event.Ended(slot, Ending.COMPLETED));
        }

        List<Command> interrupt(Slot slot)
        {
            return this.scheduler.apply(new Event.Ended(slot, Ending.INTERRUPTED));
        }

        List<Command> activated(Slot slot, Event.Yield next)
        {
            return this.scheduler.apply(new Event.Activated(slot, next));
        }

        /* An item, with its lane */
        List<Command> activated(Slot slot, String lane)
        {
            return this.scheduler.apply(new Event.Activated(slot, Event.Yield.ITEM, Optional.of(lane)));
        }
    }
}
