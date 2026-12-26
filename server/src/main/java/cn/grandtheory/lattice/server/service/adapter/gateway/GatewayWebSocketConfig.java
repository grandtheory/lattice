package cn.grandtheory.lattice.server.service.adapter.gateway;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;
import org.springframework.web.socket.server.standard.ServletServerContainerFactoryBean;

@Configuration
@EnableWebSocket
public class GatewayWebSocketConfig implements WebSocketConfigurer {
    private final GatewayWebSocketHandler handler;
    private final GatewayHandshakeInterceptor interceptor;

    public GatewayWebSocketConfig(GatewayWebSocketHandler handler, GatewayHandshakeInterceptor interceptor) {
        this.handler = handler;
        this.interceptor = interceptor;
    }

    @Override
    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        registry.addHandler(handler, "/ws/agent-gateway")
                .addInterceptors(interceptor)
                .setAllowedOriginPatterns("*");
    }

    @Bean
    public ServletServerContainerFactoryBean webSocketContainer() {
        ServletServerContainerFactoryBean container = new ServletServerContainerFactoryBean();
        container.setMaxTextMessageBufferSize(GatewayFrameCodec.MAX_FRAME_BYTES);
        container.setMaxBinaryMessageBufferSize(GatewayFrameCodec.MAX_FRAME_BYTES);
        container.setMaxSessionIdleTimeout(0L);
        return container;
    }
}
