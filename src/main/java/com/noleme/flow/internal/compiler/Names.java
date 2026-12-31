package com.noleme.flow.internal.compiler;

import com.noleme.flow.Join;
import com.noleme.flow.internal.definition.Either;
import com.noleme.flow.internal.definition.Folding;
import com.noleme.flow.internal.definition.Marker;
import com.noleme.flow.internal.definition.Opening;
import com.noleme.flow.interruption.Interruption;
import com.noleme.flow.io.input.InputExtractor;
import com.noleme.flow.io.output.Recipient;
import com.noleme.flow.node.Node;
import com.noleme.flow.node.SimpleNode;
import com.noleme.flow.stream.StreamJoin;

import java.util.Optional;

/**
 * Tells what a listener calls a node: its name, or else the type of its actor.
 */
final class Names
{
    private Names() {}

    /**
     * @return empty for a node without a name whose actor is a lambda, a method reference or an anonymous class: what the
     *         JVM or the compiler calls those changes with the code around them
     */
    static Optional<String> of(Node node)
    {
        return Optional.ofNullable(node.getName()).or(() -> actorOf(node)
            .map(Object::getClass)
            .filter(type -> !type.isHidden() && !type.isAnonymousClass())
            .map(Class::getSimpleName)
        );
    }

    /**
     * @return the actor provided by the user, empty if the node only runs code from the library
     */
    static Optional<Object> actorOf(Node node)
    {
        return switch (node) {
            case Recipient<?> _ -> Optional.empty();
            case SimpleNode<?> simple -> given(simple.getActor());
            case Join<?, ?, ?> join -> given(join.getActor());
            case StreamJoin<?, ?, ?> join -> given(join.getActor());
        };
    }

    /**
     * @return the actor that the flow gave, without what the library puts around it, whose type says nothing of the step
     */
    private static Optional<Object> given(Object actor)
    {
        return switch (actor) {
            case Opening.From<?>(var opens) -> Optional.of(opens);
            case Opening.Through<?, ?>(var opens) -> Optional.of(opens);
            case Marker.Timed<?>(var time, _) -> Optional.of(time);
            case Marker.Otherwise<?>(var fallback) -> Optional.of(fallback);
            case Folding<?, ?>(_, var add) -> Optional.of(add);
            case Marker<?> _, Either<?> _, InputExtractor<?> _, Interruption<?> _ -> Optional.empty();
            default -> Optional.of(actor);
        };
    }
}
