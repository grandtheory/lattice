package cn.grandtheory.lattice.sdk.node;

/** Handles generic {@code command} frames routed to this node. */
@FunctionalInterface
public interface CommandHandler {

    CommandReply handle(NodeCommandRequest request);
}
