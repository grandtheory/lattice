package cn.grandtheory.lattice.sdk.node;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

import cn.grandtheory.lattice.sdk.internal.JsonSupport;

final class FakeTransport implements WebSocketTransport {

    record Sent(int connectionIndex, Map<String, Object> frame) {
        String type() {
            Object value = frame.get("type");
            return value == null ? null : String.valueOf(value);
        }
    }

    static final class Connection {
        final int index;
        final URI uri;
        final String bearerToken;
        final Listener listener;

        Connection(int index, URI uri, String bearerToken, Listener listener) {
            this.index = index;
            this.uri = uri;
            this.bearerToken = bearerToken;
            this.listener = listener;
        }
    }

    final List<Connection> connections = new CopyOnWriteArrayList<>();
    final List<Sent> sent = new CopyOnWriteArrayList<>();
    volatile Consumer<Sent> onSend = ignored -> { };
    volatile int lastCloseCode;
    volatile String lastCloseReason;

    @Override
    public void connect(URI uri, String bearerToken, Listener listener) {
        int index = connections.size();
        Connection connection = new Connection(index, uri, bearerToken, listener);
        connections.add(connection);
        listener.onOpen();
    }

    @Override
    public void sendText(String text) {
        Connection connection = connections.get(connections.size() - 1);
        Sent record = new Sent(connection.index, JsonSupport.parseObject(text));
        sent.add(record);
        onSend.accept(record);
    }

    @Override
    public void close(int code, String reason) {
        lastCloseCode = code;
        lastCloseReason = reason;
        if (!connections.isEmpty()) {
            connections.get(connections.size() - 1).listener.onClose(code, reason);
        }
    }

    Connection latest() {
        return connections.get(connections.size() - 1);
    }

    void push(Connection connection, String json) {
        connection.listener.onText(json);
    }

    void pushLatest(String json) {
        latest().listener.onText(json);
    }

    List<Sent> sentOfType(String type) {
        return sent.stream().filter(record -> type.equals(record.type())).toList();
    }

    long countOfType(String type) {
        return sent.stream().filter(record -> type.equals(record.type())).count();
    }
}
