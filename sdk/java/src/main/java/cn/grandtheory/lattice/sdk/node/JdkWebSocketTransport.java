package cn.grandtheory.lattice.sdk.node;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.net.http.WebSocketHandshakeException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import cn.grandtheory.lattice.sdk.LatticeProtocol;

/** JDK {@link WebSocket} transport; only accepts an Authorization bearer header. */
public final class JdkWebSocketTransport implements WebSocketTransport {

    private final HttpClient httpClient;
    private final Object lock = new Object();
    private Connection current;
    private long sequence;

    public JdkWebSocketTransport() {
        this(HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .build());
    }

    JdkWebSocketTransport(HttpClient httpClient) {
        this.httpClient = httpClient;
    }

    @Override
    public void connect(URI uri, String bearerToken, Listener listener) {
        Connection connection;
        Connection previous;
        synchronized (lock) {
            sequence++;
            connection = new Connection(sequence, listener);
            previous = current;
            current = connection;
        }
        if (previous != null) {
            closeSocket(previous, 1000, "RECONNECT");
        }
        HttpClient client = httpClient;
        client.newWebSocketBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .header("Authorization", "Bearer " + bearerToken)
                .buildAsync(uri, new ListenerImpl(connection))
                .whenComplete((socket, failure) -> {
                    if (failure != null) {
                        boolean stale;
                        synchronized (lock) {
                            stale = current != connection;
                        }
                        if (!stale) {
                            if (isUnauthorizedHandshake(failure)) {
                                connection.listener.onClose(4401, "UNAUTHORIZED");
                            } else {
                                connection.listener.onError(failure);
                            }
                        }
                        return;
                    }
                    boolean stale;
                    synchronized (lock) {
                        stale = current != connection;
                        if (!stale && connection.socket == null) {
                            connection.socket = socket;
                        }
                    }
                    if (stale) {
                        closeSocket(connection, 1000, "STALE");
                    }
                });
    }

    @Override
    public void sendText(String text) {
        Connection connection;
        synchronized (lock) {
            connection = current;
        }
        if (connection == null) {
            throw new IllegalStateException("WebSocket is not connected");
        }
        synchronized (connection.sendLock) {
            WebSocket socket = connection.socket;
            if (socket == null || socket.isOutputClosed()) {
                throw new IllegalStateException("WebSocket is not open");
            }
            try {
                socket.sendText(text, true).get(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("WebSocket send interrupted", interrupted);
            } catch (Exception failure) {
                throw new IllegalStateException("WebSocket send failed", failure);
            }
        }
    }

    @Override
    public void close(int code, String reason) {
        Connection connection;
        synchronized (lock) {
            connection = current;
            current = null;
        }
        if (connection != null) {
            closeSocket(connection, code, reason == null ? "" : reason);
        }
    }

    static boolean isUnauthorizedHandshake(Throwable failure) {
        Throwable current = failure;
        while (current != null) {
            if (current instanceof WebSocketHandshakeException handshake) {
                HttpResponse<?> response = handshake.getResponse();
                int status = response == null ? -1 : response.statusCode();
                return status == 401 || status == 403;
            }
            current = current.getCause();
        }
        return false;
    }

    private static void closeSocket(Connection connection, int code, String reason) {
        synchronized (connection.sendLock) {
            WebSocket socket = connection.socket;
            if (socket == null) {
                return;
            }
            try {
                socket.sendClose(code, reason).get(2, TimeUnit.SECONDS);
            } catch (Exception ignored) {
                try {
                    socket.abort();
                } catch (RuntimeException alsoIgnored) {
                    // already closed
                }
            }
        }
    }

    private final class ListenerImpl implements WebSocket.Listener {
        private final Connection connection;

        ListenerImpl(Connection connection) {
            this.connection = connection;
        }

        @Override
        public void onOpen(WebSocket webSocket) {
            synchronized (lock) {
                if (current != connection) {
                    webSocket.abort();
                    return;
                }
                connection.socket = webSocket;
            }
            if (connection.opened.compareAndSet(false, true)) {
                connection.listener.onOpen();
            }
            webSocket.request(1);
        }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            int fragmentBytes = data == null ? 0
                    : data.toString().getBytes(StandardCharsets.UTF_8).length;
            String complete = null;
            synchronized (connection.messageLock) {
                if (connection.bufferBytes + fragmentBytes > LatticeProtocol.MAX_FRAME_BYTES) {
                    connection.partial.setLength(0);
                    connection.bufferBytes = 0;
                    webSocket.abort();
                    if (connection.closed.compareAndSet(false, true)) {
                        connection.listener.onError(
                                new IllegalArgumentException("inbound frame exceeds max size"));
                    }
                    return null;
                }
                if (data != null) {
                    connection.partial.append(data);
                    connection.bufferBytes += fragmentBytes;
                }
                if (last) {
                    complete = connection.partial.toString();
                    connection.partial.setLength(0);
                    connection.bufferBytes = 0;
                }
            }
            if (complete != null) {
                connection.listener.onText(complete);
            }
            webSocket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
            if (connection.closed.compareAndSet(false, true)) {
                connection.listener.onClose(statusCode, reason == null ? "" : reason);
            }
            return null;
        }

        @Override
        public void onError(WebSocket webSocket, Throwable error) {
            if (connection.closed.compareAndSet(false, true)) {
                connection.listener.onError(error);
            }
        }
    }

    private static final class Connection {
        private final long id;
        private final WebSocketTransport.Listener listener;
        private final Object sendLock = new Object();
        private final Object messageLock = new Object();
        private final StringBuilder partial = new StringBuilder();
        private int bufferBytes;
        private final AtomicBoolean opened = new AtomicBoolean();
        private final AtomicBoolean closed = new AtomicBoolean();
        private volatile WebSocket socket;

        private Connection(long id, WebSocketTransport.Listener listener) {
            this.id = id;
            this.listener = listener;
        }
    }
}
