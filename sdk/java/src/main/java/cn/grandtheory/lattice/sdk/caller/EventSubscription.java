package cn.grandtheory.lattice.sdk.caller;

import java.io.InputStream;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import cn.grandtheory.lattice.sdk.LatticeException;

/**
 * Handle for an SSE event subscription opened by
 * {@link LatticeClient#streamEvents(String, String, long, java.util.function.Consumer)}.
 */
public final class EventSubscription implements AutoCloseable {

    private final AtomicBoolean closed = new AtomicBoolean();
    private final CountDownLatch terminal = new CountDownLatch(1);
    private final InputStream body;
    private volatile Thread reader;
    private volatile String lastEventId;
    private volatile LatticeException error;

    EventSubscription(InputStream body) {
        this.body = body;
    }

    void attachReader(Thread reader) {
        this.reader = reader;
    }

    void markClosed() {
        terminal.countDown();
    }

    void recordLastEventId(String lastEventId) {
        this.lastEventId = lastEventId;
    }

    void recordError(LatticeException error) {
        this.error = error;
    }

    public boolean isClosed() {
        return closed.get() || terminal.getCount() == 0;
    }

    public Optional<String> lastEventId() {
        return Optional.ofNullable(lastEventId);
    }

    public Optional<LatticeException> error() {
        return Optional.ofNullable(error);
    }

    /** Waits until the stream ends; returns true when it terminated before the timeout. */
    public boolean awaitTermination(Duration timeout) throws InterruptedException {
        long millis = timeout == null ? 0 : Math.max(0, timeout.toMillis());
        return terminal.await(millis, TimeUnit.MILLISECONDS);
    }

    void awaitReaderToStop() {
        Thread current = reader;
        if (current != null) {
            try {
                current.join(5000);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        terminal.countDown();
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            try {
                body.close();
            } catch (Exception ignored) {
                // closing is best-effort
            }
            Thread current = reader;
            if (current != null) {
                current.interrupt();
            }
            terminal.countDown();
        }
    }
}
