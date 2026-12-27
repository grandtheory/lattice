package cn.grandtheory.lattice.sdk.node;

/**
 * Outbound sink for replaying historical events for one Gateway subscription.
 *
 * <p>The sink is valid only while the {@link EventReplayHandler} invocation is running.
 * It becomes cancelled when the handler returns or throws, or on {@code unsubscribe},
 * same-{@code subscriptionId} replacement, disconnect/reconnect, fatal close, or node
 * close; {@link #isCancelled()} then returns {@code true}. Handlers should stop promptly
 * and must not retain the sink after returning.</p>
 *
 * <p>While active, {@link #send(StreamEvent)} sends an {@code event} frame using the
 * subscription's {@code connectionId} and {@code epoch}. Events must belong to the
 * subscribed {@code streamId}, have a sequence greater than the request's
 * {@code sinceSeq} and strictly increasing within this sink, be serializable, and fit
 * the Gateway frame limit. Invalid events throw {@link IllegalArgumentException}.
 * Once cancelled or stale, {@code send} returns {@code false} without writing a frame
 * (cancellation is checked before event validation).</p>
 *
 * <p>Replayed events are not added to the node's publish buffer or pending resend set.
 * Applications own persistence and the replay cursor across reconnects.</p>
 */
public interface EventReplaySink {

    /**
     * Sends one historical event for this subscription.
     *
     * @return {@code true} if the frame was written; {@code false} if the subscription
     *         was cancelled, the handler has already returned, or the connection/epoch is
     *         no longer current
     * @throws IllegalArgumentException if the sink is active and {@code event} is null,
     *         belongs to another stream, does not advance beyond {@code sinceSeq} within
     *         this sink, or cannot fit a Gateway frame
     */
    boolean send(StreamEvent event);

    /**
     * Returns whether this sink has been cancelled or invalidated (unsubscribe,
     * replacement, disconnect/reconnect, fatal close, node close, or handler return).
     */
    boolean isCancelled();
}
