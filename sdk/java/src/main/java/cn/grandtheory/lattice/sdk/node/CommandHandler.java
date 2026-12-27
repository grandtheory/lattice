package cn.grandtheory.lattice.sdk.node;

/** Handles generic {@code command} frames routed to this node. */
@FunctionalInterface
public interface CommandHandler {

    CommandReply handle(NodeCommandRequest request);

    /**
     * Optional decision taken on the command worker before the SDK sends an ack.
     * The default keeps the v1.0/v1.1 behavior: acknowledge, invoke
     * {@link #handle(NodeCommandRequest)}, then send the result.
     */
    default CommandDecision beforeAck(NodeCommandRequest request) {
        return CommandDecision.ackAndHandle();
    }
}
