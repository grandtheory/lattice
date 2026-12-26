package cn.grandtheory.lattice.sdk.node;

/**
 * Application-managed replay for Gateway {@code subscribe} frames.
 *
 * <p>When configured on {@link LatticeNode.Builder#eventReplayHandler(EventReplayHandler)},
 * this handler replaces the SDK's default in-memory buffer replay. It runs on a virtual
 * worker thread for each valid subscription and must send historical events through the
 * supplied {@link EventReplaySink}. Runtime exceptions are logged and do not disconnect
 * the node. The sink is scoped to this invocation: it is cancelled when the handler
 * returns or throws and must not be used asynchronously afterwards.</p>
 */
@FunctionalInterface
public interface EventReplayHandler {

    /**
     * Replays historical events for one validated subscription.
     *
     * @param request validated subscribe request snapshot
     * @param sink outbound sink bound to this subscription's current connection/epoch
     */
    void replay(SubscribeRequest request, EventReplaySink sink);
}
