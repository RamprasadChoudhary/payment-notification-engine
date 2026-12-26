package com.paymentengine.websocket;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.ConcurrentWebSocketSessionDecorator;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

/** Serves /ws/payments/{paymentId}: first the payment's history, then each new event as it happens. */
@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentSocketHandler extends TextWebSocketHandler {

    private static final String LISTENER = "listener";
    private static final int SEND_TIME_LIMIT_MS = 5_000;
    private static final int BUFFER_LIMIT_BYTES = 64 * 1024;

    private final PaymentUpdateChannel channel;
    private final PaymentHistory history;

    @Override
    public void afterConnectionEstablished(WebSocketSession rawSession) throws IOException {
        // History and live updates are sent from different threads, which a plain session does not allow.
        var session = new ConcurrentWebSocketSessionDecorator(rawSession, SEND_TIME_LIMIT_MS, BUFFER_LIMIT_BYTES);
        String path = session.getUri().getPath();
        String paymentId = path.substring(path.lastIndexOf('/') + 1);
        MessageListener listener = (message, pattern) ->
                send(session, new String(message.getBody(), StandardCharsets.UTF_8));
        session.getAttributes().put(LISTENER, listener);

        try {
            // Subscribe first, so nothing is missed in between. An event may then arrive twice.
            channel.subscribe(paymentId, listener);
            history.of(paymentId).forEach(update -> send(session, channel.toJson(update)));
        } catch (RuntimeException e) {
            // Better to close, so the client reconnects, than to stay open without updates.
            log.warn("Could not start live updates for {}", paymentId, e);
            unsubscribe(session);
            session.close(CloseStatus.SERVER_ERROR);
        }
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        unsubscribe(session);
    }

    private void unsubscribe(WebSocketSession session) {
        if (session.getAttributes().remove(LISTENER) instanceof MessageListener listener) {
            try {
                channel.unsubscribe(listener);
            } catch (RuntimeException e) {
                // Redis is down. The listener itself is already removed at this point.
                log.warn("Could not unsubscribe a closed connection", e);
            }
        }
    }

    private static void send(WebSocketSession session, String json) {
        if (!session.isOpen()) {
            return;
        }
        try {
            session.sendMessage(new TextMessage(json));
        } catch (IOException | IllegalStateException e) {
            // The client is gone or too slow. Closing makes Spring call afterConnectionClosed.
            log.debug("Closing a connection that cannot be written to", e);
            try {
                session.close(CloseStatus.SESSION_NOT_RELIABLE);
            } catch (IOException ignored) {
                // Already closed.
            }
        }
    }
}
