package com.noleme.flow.impl.parallel.runtime.state;

import com.noleme.flow.impl.parallel.compiler.ParallelIndexes;
import com.noleme.flow.impl.pipeline.runtime.node.OffsetNode;
import com.noleme.flow.node.Node;
import com.noleme.flow.stream.StreamAccumulator;
import com.noleme.flow.stream.StreamGenerator;
import com.noleme.flow.stream.StreamNode;

import java.util.*;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.stream.Collectors;

/**
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/12/14
 */
@SuppressWarnings("rawtypes")
public class RuntimeState
{
    private final ParallelismState parallelism = new ParallelismState();
    /* Each stream generation offset has its own checklist (hence why we index by the offset generator, and not the generator itself) */
    private final Map<OffsetNode, Set<OffsetNode>> streamChecklist = new HashMap<>();
    private final Set<Node> waiting = new HashSet<>();
    private final Set<Node> submitted = new HashSet<>();
    private final Set<Node> completed = new HashSet<>();
    private final Set<Node> blocked = new HashSet<>();
    private final Set<StreamGenerator> submittedGenerators = new HashSet<>();
    private final ParallelIndexes indexes;
    private final RRWLock blockLock = new RRWLock();
    private final RRWLock streamLock = new RRWLock();

    public RuntimeState(ParallelIndexes indexes)
    {
        this.indexes = indexes.copy();
    }

    public RuntimeState queue(Node node)
    {
        this.waiting.add(node);
        return this;
    }

    public RuntimeState queueAll(Collection<Node> nodes)
    {
        this.waiting.addAll(nodes);
        return this;
    }

    public RuntimeState submit(Node node)
    {
        if (node instanceof OffsetNode && ((OffsetNode) node).getNode() instanceof StreamGenerator)
            this.submittedGenerators.add((StreamGenerator) ((OffsetNode) node).getNode());

        this.submitted.add(node);
        return this;
    }

    public RuntimeState unsubmit(Node node)
    {
        if (node instanceof OffsetNode && ((OffsetNode) node).getNode() instanceof StreamGenerator)
            this.submittedGenerators.remove(((OffsetNode) node).getNode());

        this.submitted.remove(node);
        return this;
    }

    public RuntimeState complete(Node node)
    {
        this.completed.add(node);
        return this;
    }

    public RuntimeState block(Node node)
    {
        try {
            this.blockLock.write.lock();
            this.blocked.add(node);
            return this;
        }
        finally {
            this.blockLock.write.unlock();
        }
    }

    public RuntimeState blockAll(Collection<Node> nodes)
    {
        try {
            this.blockLock.write.lock();
            for (Node node : nodes)
                blockBranch(node, this.blocked);
            return this;
        }
        finally {
            this.blockLock.write.unlock();
        }
    }

    public Iterator<Node> waitingIterator()
    {
        return this.waiting.iterator();
    }

    public boolean isWaiting(Node node)
    {
        return this.waiting.contains(node);
    }

    public boolean isSubmitted(Node node)
    {
        if (node instanceof StreamGenerator)
            return this.submittedGenerators.contains(node);

        return this.submitted.contains(node);
    }

    public boolean isCompleted(Node node)
    {
        if (node instanceof StreamNode)
            return this.isStreamComplete((StreamNode) node);

        return this.completed.contains(node);
    }

    public boolean isBlocked(Node node)
    {
        try {
            this.blockLock.read.lock();
            return this.blocked.contains(node);
        }
        finally {
            this.blockLock.read.unlock();
        }
    }

    public boolean hasWaiting()
    {
        return !this.waiting.isEmpty();
    }

    public boolean hasSubmitted()
    {
        return !this.submitted.isEmpty();
    }

    /**
     * @return the number of nodes submitted for execution whose completion wasn't processed yet
     */
    public int submittedCount()
    {
        return this.submitted.size();
    }

    /**
     *
     * @param node
     * @return
     */
    private StreamGenerator<?, ?> getGenerator(Node node)
    {
        return node instanceof StreamGenerator
            ? (StreamGenerator<?, ?>) node
            : this.indexes.generators.get(node)
        ;
    }

    /**
     *
     * @param offsetGenerator
     */
    public void initiateStream(OffsetNode offsetGenerator)
    {
        try {
            this.streamLock.write.lock();
            StreamGenerator generator = (StreamGenerator) offsetGenerator.getNode();

            this.streamChecklist.put(offsetGenerator, this.indexes.streamNodes.get(generator).stream()
                .map(sn -> new OffsetNode(sn, offsetGenerator.getOffset()))
                .collect(Collectors.toCollection(ConcurrentSkipListSet::new))
            );

            this.parallelism.increase(generator);
        }
        finally {
            this.streamLock.write.unlock();
        }
    }

    /**
     * Checks a completed stream node off its item's checklist.
     *
     * @param node
     */
    public void completeStreamItem(OffsetNode node)
    {
        try {
            this.streamLock.write.lock();
            this.checkOff(node, List.of(node));
        }
        finally {
            this.streamLock.write.unlock();
        }
    }

    /**
     * Ends the branch of an item that was interrupted at this node: the node, and the stream nodes downstream of it, which are blocked and never run.
     * Other branches of the same item go on.
     *
     * @param node
     */
    public void terminateStream(OffsetNode node)
    {
        try {
            this.streamLock.write.lock();

            List<Node> branch = new ArrayList<>();
            Queue<Node> queue = new LinkedList<>(List.of(node));
            while (!queue.isEmpty())
            {
                Node current = queue.poll();
                branch.add(current);
                for (Node downstream : current.getDownstream())
                {
                    if (downstream instanceof OffsetNode)
                        queue.add(downstream);
                }
            }

            this.checkOff(node, branch);
        }
        finally {
            this.streamLock.write.unlock();
        }
    }

    /**
     * An item ends once, when its checklist empties: the checklist is then dropped, so that later calls for the same item change nothing.
     * Ending an item twice used to bring the parallelism count to 0 while items were still running, or below 0 so that the stream never completed.
     */
    private void checkOff(OffsetNode node, Collection<Node> nodes)
    {
        StreamGenerator generator = this.getGenerator(node.getNode());
        OffsetNode key = new OffsetNode(generator, node.getOffset());
        Set<OffsetNode> checklist = this.streamChecklist.get(key);

        if (checklist == null)
            return;

        checklist.removeAll(nodes);

        if (checklist.isEmpty())
        {
            this.streamChecklist.remove(key);
            this.parallelism.decrease(generator);
        }
    }

    /**
     * Queues the accumulators fed by an exhausted generator's stream. A stream that ends without completing any item has nothing else to queue them.
     *
     * @param generator
     */
    public void queueAccumulators(StreamGenerator<?, ?> generator)
    {
        List<Node> streamNodes = new ArrayList<>(this.indexes.streamNodes.get(generator));
        streamNodes.add(generator);

        for (Node node : streamNodes)
        {
            for (Node downstream : node.getDownstream())
            {
                if (downstream instanceof StreamAccumulator && !this.completed.contains(downstream) && !this.submitted.contains(downstream))
                    this.waiting.add(downstream);
            }
        }
    }

    /**
     *
     * @param accumulator
     * @return
     */
    public boolean isStreamComplete(StreamAccumulator<?, ?> accumulator)
    {
        try {
            this.streamLock.read.lock();
            StreamGenerator generator = this.getGenerator(accumulator.getSimpleUpstream());

            if (this.isWaiting(generator))
                return false;

            /* A stream that never started has no parallelism count: once its generator is exhausted, it is complete */
            return !this.parallelism.has(generator) || this.parallelism.isIdle(generator);
        }
        finally {
            this.streamLock.read.unlock();
        }
    }

    /**
     *
     * @param node
     * @return
     */
    public boolean isStreamComplete(StreamNode node)
    {
        try {
            this.streamLock.read.lock();
            StreamGenerator generator = this.indexes.generators.get(node);

            /* If the stream was never started, it cannot be completed */
            if (!this.parallelism.has(generator))
                return false;
            /* If the generator is still in waiting, it cannot be completed */
            if (this.isWaiting(generator))
                return false;

            /* If the generator is not in waiting and parallelism count is set to 0, all downstream stream nodes should be completed */
            return this.parallelism.isIdle(generator);
        }
        finally {
            this.streamLock.read.unlock();
        }
    }

    /**
     *
     * @param generatorNode
     * @return
     */
    public boolean hasReachedMaxParallelism(StreamGenerator generatorNode)
    {
        return this.parallelism.hasReachedMax(generatorNode);
    }

    /**
     * Blocks a node and everything downstream of it, except stream accumulators, which accumulate whatever items did
     * complete.
     */
    private static void blockBranch(Node n, Set<Node> blocked)
    {
        Queue<Node> q = new ArrayDeque<>();
        q.add(n);
        while (!q.isEmpty())
        {
            Node node = q.poll();
            if (node instanceof StreamAccumulator)
                continue;

            blocked.add(node);
            q.addAll(node.getDownstream());
        }
    }
}
