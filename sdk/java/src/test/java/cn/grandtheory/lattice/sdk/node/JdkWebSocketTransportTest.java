package cn.grandtheory.lattice.sdk.node;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocketHandshakeException;
import java.util.Map;

import javax.net.ssl.SSLSession;

import org.junit.jupiter.api.Test;

class JdkWebSocketTransportTest {

    @Test
    void detectsUnauthorizedHandshakeResponses() {
        assertThat(JdkWebSocketTransport.isUnauthorizedHandshake(
                new WebSocketHandshakeException(response(401)))).isTrue();
        assertThat(JdkWebSocketTransport.isUnauthorizedHandshake(
                new WebSocketHandshakeException(response(403)))).isTrue();
        assertThat(JdkWebSocketTransport.isUnauthorizedHandshake(
                new WebSocketHandshakeException(response(503)))).isFalse();
        assertThat(JdkWebSocketTransport.isUnauthorizedHandshake(
                new RuntimeException("wrap", new WebSocketHandshakeException(response(401)))))
                .isTrue();
        assertThat(JdkWebSocketTransport.isUnauthorizedHandshake(
                new RuntimeException("network"))).isFalse();
    }

    private static HttpResponse<String> response(int status) {
        return new HttpResponse<>() {
            @Override
            public int statusCode() {
                return status;
            }

            @Override
            public HttpRequest request() {
                return null;
            }

            @Override
            public java.util.Optional<HttpResponse<String>> previousResponse() {
                return java.util.Optional.empty();
            }

            @Override
            public HttpHeaders headers() {
                return HttpHeaders.of(Map.of(), (name, value) -> true);
            }

            @Override
            public String body() {
                return "";
            }

            @Override
            public java.util.Optional<SSLSession> sslSession() {
                return java.util.Optional.empty();
            }

            @Override
            public URI uri() {
                return URI.create("ws://127.0.0.1/ws/agent-gateway");
            }

            @Override
            public HttpClient.Version version() {
                return HttpClient.Version.HTTP_1_1;
            }
        };
    }
}
