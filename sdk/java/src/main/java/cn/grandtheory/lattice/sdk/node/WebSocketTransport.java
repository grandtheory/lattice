package cn.grandtheory.lattice.sdk.node;

import java.net.URI;

/** Transport abstraction for the outbound Gateway WebSocket connection. */
public interface WebSocketTransport {

    void connect(URI uri, String bearerToken, Listener listener);

    void sendText(String text);

    void close(int code, String reason);

    /** Callbacks invoked by a transport implementation. */
    interface Listener {
        void onOpen();

        void onText(String message);

        void onClose(int code, String reason);

        void onError(Throwable error);
    }
}
