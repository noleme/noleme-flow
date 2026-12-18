package com.noleme.flow.impl.pipeline.compiler.pass;

import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.impl.pipeline.compiler.stream.StreamPipeline;
import com.noleme.flow.node.Node;
import com.noleme.flow.stream.StreamGenerator;
import com.noleme.flow.stream.StreamNode;

import java.util.*;
import java.util.stream.Collectors;

/**
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/12/13
 */
public class StreamAggregationPass implements PipelineCompilerPass
{
    @Override
    public Collection<Node> run(Collection<Node> nodes) throws CompilationException
    {
        LinkedList<Node> nodeList = nodes instanceof LinkedList
            ? (LinkedList<Node>)nodes
            : new LinkedList<>(nodes)
        ;

        LinkedList<Node> compiled = this.compileStreams(nodeList);
        moveDownstreamAfterStreams(compiled);
        return compiled;
    }

    /**
     * A StreamPipeline is inserted after the stream's last pivot, while the topological order only puts a node after the stream nodes it depends on.
     * A node downstream of the stream, such as an accumulator on a branch that doesn't need that pivot, can then sit before the StreamPipeline
     * and run before the stream does, accumulating nothing. This moves every such node right after its StreamPipeline, keeping their relative order.
     *
     * @param nodes
     */
    private static void moveDownstreamAfterStreams(LinkedList<Node> nodes)
    {
        for (Node candidate : new ArrayList<>(nodes))
        {
            if (!(candidate instanceof StreamPipeline))
                continue;

            StreamPipeline stream = (StreamPipeline) candidate;
            Set<Node> downstream = downstreamOf(stream);
            List<Node> before = nodes.subList(0, nodes.indexOf(stream));
            List<Node> moved = new ArrayList<>();
            for (Node node : before)
            {
                Node key = node instanceof StreamPipeline ? ((StreamPipeline) node).getGeneratorNode() : node;
                if (downstream.contains(key))
                    moved.add(node);
            }

            if (moved.isEmpty())
                continue;

            nodes.removeAll(moved);
            nodes.addAll(nodes.indexOf(stream) + 1, moved);
        }
    }

    /**
     * @return every node that depends, directly or not, on the stream's generator or stream nodes, those excluded
     */
    private static Set<Node> downstreamOf(StreamPipeline stream)
    {
        Set<Node> members = new HashSet<>(stream.getNodes());
        members.add(stream.getGeneratorNode());

        Set<Node> downstream = new HashSet<>();
        Queue<Node> queue = new LinkedList<>(members);
        while (!queue.isEmpty())
        {
            for (Node next : queue.poll().getRequiredBy())
            {
                if (!members.contains(next) && downstream.add(next))
                    queue.add(next);
            }
        }
        return downstream;
    }

    /**
     *
     * @param nodes
     * @return
     * @throws CompilationException
     */
    private LinkedList<Node> compileStreams(LinkedList<Node> nodes) throws CompilationException
    {
        /* Look for every stream node generator and initialize a StreamPipelineNode for each one */
        Map<String, StreamPipeline> streamDictionary = nodes.stream()
            .filter(n -> n instanceof StreamGenerator)
            .collect(Collectors.toMap(Node::getUid, n -> new StreamPipeline((StreamGenerator)n)))
        ;

        /* If we couldn't identify a generator, then we don't need to compile any stream */
        if (streamDictionary.isEmpty())
            return nodes;

        Map<String, List<StreamPipeline>> pivotDictionary = new HashMap<>();

        /* Walk the compiled node list in reverse and build StreamPipelineNode contents */
        var reverseIterator = nodes.listIterator(nodes.size());
        while (reverseIterator.hasPrevious())
        {
            Node node = reverseIterator.previous();

            if (node instanceof StreamGenerator)
            {
                var pipelineNode = streamDictionary.get(node.getUid());

                computePotentialPivots(node, pipelineNode, pivotDictionary);
                reverseIterator.remove();
            }
            /* If the node is a stream node, we attempt to register it to a StreamPipelineNode and look for pivot non-stream nodes */
            else if (node instanceof StreamNode)
            {
                StreamGenerator generator = searchGenerator(node);

                if (generator == null)
                    throw new CompilationException("No parent stream generator could be found for stream node "+node.getUid());

                var pipelineNode = streamDictionary.get(generator.getUid());

                pipelineNode.push(node);
                computePotentialPivots(node, pipelineNode, pivotDictionary);
                reverseIterator.remove();
            }
            /* If we previously found the current node to be a pivot, we insert the corresponding StreamPipelineNode right after it */
            else if (pivotDictionary.containsKey(node.getUid()))
            {
                for (StreamPipeline streamNode : pivotDictionary.get(node.getUid()))
                {
                    if (streamNode.getPivot() != null)
                        continue;

                    reverseIterator.set(streamNode);
                    reverseIterator.add(node);
                    streamNode.setPivot(node.getUid());
                }
            }

            /* If we reached the end of the nodes stack, we have to make sure there aren't any remaining stream nodes without pivots (stream entry points) */
            if (!reverseIterator.hasPrevious())
            {
                streamDictionary.values().stream()
                    .filter(n -> n.getPivot() == null)
                    .forEach(nodes::push)
                ;
            }
        }

        return nodes;
    }

    /**
     *
     * @param node
     * @param pipelineNode
     * @param pivotDictionary
     */
    private static void computePotentialPivots(Node node, StreamPipeline pipelineNode, Map<String, List<StreamPipeline>> pivotDictionary)
    {
        var potentialPivots = getPivots(node);

        if (!potentialPivots.isEmpty())
        {
            if (pipelineNode.getPotentialPivots() == null)
                pipelineNode.setPotentialPivots(potentialPivots);
            else
                pipelineNode.getPotentialPivots().addAll(potentialPivots);

            for (String pivotUid : potentialPivots)
            {
                if (!pivotDictionary.containsKey(pivotUid))
                    pivotDictionary.put(pivotUid, new ArrayList<>());

                pivotDictionary.get(pivotUid).add(pipelineNode);
            }
        }
    }

    /**
     *
     * @param node
     * @return
     */
    public static StreamGenerator searchGenerator(Node node)
    {
        for (Node usn : node.getUpstream())
        {
            if (usn instanceof StreamGenerator)
                return (StreamGenerator) usn;
            else if (usn instanceof StreamNode)
                return searchGenerator(usn);
        }

        return null;
    }

    /**
     *
     * @param node
     * @return
     */
    private static Set<String> getPivots(Node node)
    {
        return node.getUpstream().stream()
            .filter(n -> !(n instanceof StreamNode))
            .map(Node::getUid)
            .collect(Collectors.toSet())
        ;
    }
}
