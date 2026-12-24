/**
 * Structures data-processing programs as a DAG of actors, compiled into a serial or a parallel runtime.
 * <p>
 * {@code com.noleme.flow.internal} holds what the runtimes share, and is not exported: {@code definition} is what nodes say
 * to the rest, {@code compiler} turns a graph of them into the {@code model}, {@code execution} runs a single step of it,
 * {@code heap} holds the values of a run, and {@code stream} the state of related streams. How a runtime goes through the
 * model is in its own package, {@code impl.pipeline} or {@code impl.parallel}.
 */
module com.noleme.flow
{
    requires org.slf4j;

    exports com.noleme.flow;
    exports com.noleme.flow.actor.accumulator;
    exports com.noleme.flow.actor.extractor;
    exports com.noleme.flow.actor.generator;
    exports com.noleme.flow.actor.loader;
    exports com.noleme.flow.actor.transformer;
    exports com.noleme.flow.annotation;
    exports com.noleme.flow.compiler;
    exports com.noleme.flow.interruption;
    exports com.noleme.flow.io.input;
    exports com.noleme.flow.io.output;
    exports com.noleme.flow.listener;
    exports com.noleme.flow.node;
    exports com.noleme.flow.slice;
    exports com.noleme.flow.state;
    exports com.noleme.flow.state.store;
    exports com.noleme.flow.stream;
    exports com.noleme.flow.impl.parallel;
    exports com.noleme.flow.impl.pipeline;
}
