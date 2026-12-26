package cn.grandtheory.lattice.sdk.node;

/** Connection lifecycle state of a Lattice node. */
public enum NodeState {
    DISCONNECTED,
    CONNECTING,
    HANDSHAKE,
    ESTABLISHED,
    STOPPED
}
