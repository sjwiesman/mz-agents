package shipping;

import java.io.IOException;
import java.util.Optional;

/** The client of an existing service. It knows nothing about workflows. */
public interface Carrier {
    /** Books a truck for an order and returns its number. The same request ID never books twice. */
    String reserve(String requestId, String orderId, String zone, long boxes) throws IOException, Declined;

    /** Finds an earlier booking. */
    Optional<String> find(String requestId, String orderId) throws IOException;

    /** The carrier will not take the order. */
    final class Declined extends Exception {
        private static final long serialVersionUID = 1L;

        public Declined(String reason) {
            super(reason);
        }
    }
}
