package com.noleme.flow.internal;

import com.noleme.flow.node.Node;
import com.noleme.flow.slice.SliceApplication;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Tells where a node comes from in the compiler's error messages, when a slice created it. The compiled flow doesn't
 * hold it.
 */
final class Origins
{
    private Origins() {}

    /**
     * Labels a node with its id, and the slice application that created it, if one did, as a path such as
     * {@code report#1/parse#2}. The applications of each slice are numbered in the order their nodes are discovered, so
     * two builds of the same graph give the same paths.
     *
     * @param id the node to label
     * @param discovered every node of the graph, in the compiler's discovery order
     */
    static String describe(NodeId id, List<Node> discovered)
    {
        Map<String, Integer> counts = new HashMap<>();
        Map<SliceApplication, String> paths = new HashMap<>();
        for (Node node : discovered)
            node.getOrigin().ifPresent(origin -> path(origin, counts, paths));

        return discovered.stream()
            .filter(node -> node.getUid().equals(id.uid()))
            .findFirst()
            .flatMap(Node::getOrigin)
            .map(origin -> id + " (in " + paths.get(origin) + ")")
            .orElseGet(id::toString)
        ;
    }

    private static String path(SliceApplication application, Map<String, Integer> counts, Map<SliceApplication, String> paths)
    {
        if (!paths.containsKey(application))
        {
            /* Enclosing applications first, so that report#1 is numbered before the parse#1 it applied */
            String enclosing = application.enclosing().map(e -> path(e, counts, paths) + "/").orElse("");
            String slice = application.slice().orElse("slice");
            paths.put(application, enclosing + slice + "#" + counts.merge(slice, 1, Integer::sum));
        }
        return paths.get(application);
    }
}
