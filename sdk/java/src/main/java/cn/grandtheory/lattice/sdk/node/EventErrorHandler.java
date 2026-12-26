package cn.grandtheory.lattice.sdk.node;

import cn.grandtheory.lattice.sdk.LatticeException;

/** Optional callback invoked when the Gateway rejects a published event. */
@FunctionalInterface
public interface EventErrorHandler {

    void onEventError(StreamEvent event, LatticeException error);
}
