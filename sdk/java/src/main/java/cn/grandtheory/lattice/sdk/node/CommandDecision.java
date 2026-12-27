package cn.grandtheory.lattice.sdk.node;

import java.util.Objects;

/**
 * Decision returned by {@link CommandHandler#beforeAck(NodeCommandRequest)} before
 * the SDK sends an ack for a command. Immutable value object.
 */
public final class CommandDecision {

    public enum Action {
        /** Acknowledge, invoke {@link CommandHandler#handle(NodeCommandRequest)}, then send result. */
        ACK_AND_HANDLE,
        /** Do not ack; send the supplied reply as the command result. */
        RESULT_ONLY,
        /** Send ack only; do not invoke the handler and do not send a result. */
        ACK_ONLY
    }

    private static final CommandDecision ACK_AND_HANDLE =
            new CommandDecision(Action.ACK_AND_HANDLE, null);
    private static final CommandDecision ACK_ONLY =
            new CommandDecision(Action.ACK_ONLY, null);

    private final Action action;
    private final CommandReply reply;

    private CommandDecision(Action action, CommandReply reply) {
        this.action = Objects.requireNonNull(action, "action");
        this.reply = reply;
    }

    public static CommandDecision ackAndHandle() {
        return ACK_AND_HANDLE;
    }

    public static CommandDecision resultOnly(CommandReply reply) {
        Objects.requireNonNull(reply, "reply");
        return new CommandDecision(Action.RESULT_ONLY, reply);
    }

    public static CommandDecision ackOnly() {
        return ACK_ONLY;
    }

    public Action action() {
        return action;
    }

    /** Non-null only when {@link #action()} is {@link Action#RESULT_ONLY}. */
    public CommandReply reply() {
        return reply;
    }
}
