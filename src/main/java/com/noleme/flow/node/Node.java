package com.noleme.flow.node;

import com.noleme.flow.DeadLetter;
import com.noleme.flow.Wrapper;
import com.noleme.flow.FlowIn;
import com.noleme.flow.FlowOut;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.slice.SliceApplication;

import java.util.List;
import java.util.Optional;

/**
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/01
 */
public sealed interface Node extends Comparable<Node> permits AbstractNode, FlowIn, FlowOut, Fallible
{
    /**
     * Returns a unique identifier for the node within a flow DAG.
     *
     * @return the node UID
     */
    String getUid();

    /**
     * Returns a user-specified name for the node within a flow DAG.
     * The name can be used to clarify logs and traces when a specific actor is used at multiple places within a DAG.
     *
     * @return the node name, null if none was specified
     */
    String getName();

    /**
     * Returns the slice application that created the node, for error messages and tools. No runtime reads it.
     *
     * @return the node's origin, empty if no slice created it
     */
    Optional<SliceApplication> getOrigin();

    /**
     * Returns the line of code that created the node, such as {@code Orders.java:42}, for error messages, logs and tools.
     *
     * @return the node's location, empty if the code was compiled without its line numbers
     */
    Optional<String> getLocation();

    /**
     * Returns the list of downstream nodes, ie. nodes which require the current node's output in order to be executed.
     *
     * @return the list of downstream nodes, read-only
     */
    List<Node> getDownstream();

    /**
     * Returns the list of upstream nodes, ie. nodes which output is required in order to execute the current node.
     * For Source nodes, this should be empty.
     * For Pipe and Sink nodes, this should be a list of size 1.
     * For Join nodes, this should be a list of size 2.
     *
     * @return the list of upstream nodes
     */
    List<Node> getUpstream();

    /**
     * Returns the list of downstream requirements over the current node, ie. nodes which cannot be executed until the current node is.
     * There can be any number of requirements for a given node.
     *
     * @return the list of downstream requirement nodes, read-only
     */
    List<Node> getRequiredBy();

    /**
     * Returns the list of upstream requirement nodes, ie. nodes which need to complete before the current node is executed:
     * its upstream nodes, the nodes it waits for through {@code waitFor(…)}, whose outputs it ignores, and the nodes that its
     * error branches depend on.
     * There can be any number of requirements for a given node.
     *
     * @return the list of upstream requirement nodes, read-only
     */
    List<Node> getRequirements();

    /**
     * Returns the nodes of other streams this node is related to without either waiting for the other, in both
     * directions: a join and the node whose last value it reads, a stream and what ends it through {@code until(…)}.
     *
     * @return the list of related nodes, read-only
     */
    List<Node> getRelated();

    /**
     * Returns what is told of the failures of the node's step, if {@code nonFatal(…)} said that they don't fail the run.
     *
     * @return empty if they do
     */
    Optional<Loader<DeadLetter<Object>>> getLetters();

    /**
     * Returns what the node's step is called through, if {@code with(…)} said so.
     */
    Optional<Wrapper> getWrapper();

    @Override
    default int compareTo(Node o)
    {
        return this.getUid().compareTo(o.getUid());
    }
}
