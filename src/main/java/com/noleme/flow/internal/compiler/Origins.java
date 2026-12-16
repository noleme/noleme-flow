package com.noleme.flow.internal.compiler;

import com.noleme.flow.node.Node;
import com.noleme.flow.slice.SliceApplication;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Tells which slices created the nodes of a graph, for errors and logs.
 */
final class Origins
{
    /* Without the line, which only the outermost application of a path tells */
    private final Map<SliceApplication, String> paths = new HashMap<>();

    /**
     * @param discovered every node of the graph, in the compiler's discovery order
     */
    Origins(List<Node> discovered)
    {
        Map<String, Integer> counts = new HashMap<>();
        for (Node node : discovered)
            node.getOrigin().ifPresent(origin -> this.number(origin, counts));
    }

    /**
     * Tells which application of a slice created a node, if one did, as a path and the line of the flow it starts from, such
     * as {@code report#1/parse#2, Reports.java:14}. The applications of each slice are numbered in the order their nodes
     * are discovered, so two builds of the same graph give the same paths.
     */
    Optional<String> of(Node node)
    {
        return node.getOrigin().map(origin ->
            this.paths.get(origin) + outermost(origin).location().map(line -> ", " + line).orElse("")
        );
    }

    private String number(SliceApplication application, Map<String, Integer> counts)
    {
        if (!this.paths.containsKey(application))
        {
            /* Enclosing applications first, so that report#1 is numbered before the parse#1 it applied */
            String enclosing = application.enclosing().map(e -> this.number(e, counts) + "/").orElse("");
            String slice = application.slice().orElse("slice");
            this.paths.put(application, enclosing + slice + "#" + counts.merge(slice, 1, Integer::sum));
        }
        return this.paths.get(application);
    }

    private static SliceApplication outermost(SliceApplication application)
    {
        return application.enclosing().map(Origins::outermost).orElse(application);
    }
}
