package com.notify.notify;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/**
 * LSP (Liskov Substitution Principle) compliance tests for every ChannelAdapter
 * implementation. See docs/02-low-level-design.md §3.1 for the contract:
 *
 *   - send() NEVER returns null
 *   - accepted=true  → providerMessageId is present, failure is absent
 *   - accepted=false → failure is PERMANENT and classified with an errorCode
 *   - the only permitted exception is TransientProviderError (caller retries)
 *   - provider() is never null
 *
 * HOW TO USE IN THE REAL SERVICE:
 *   1. Delete the "illustrative contract types" and "illustrative stub adapters"
 *      sections below and import the production classes instead.
 *   2. Keep AdapterContractTest and add one tiny subclass per implementation.
 *   3. Register every adapter in ALL_REGISTERED so the discovery sweep covers
 *      any adapter that a ProviderRouter could be handed.
 */
public class ChannelAdapterLspContractTest {

    // ====================================================================
    // Illustrative contract types — replace with production imports
    // ====================================================================

    enum Channel { PUSH, EMAIL, SMS }

    enum Provider { SENDGRID, FCM, TWILIO }

    enum FailureKind { TRANSIENT, PERMANENT }

    record Message(Channel channel, String recipient, String subject, String body) {}

    record DeliveryResult(
            boolean accepted,
            String providerMessageId,
            FailureKind failure,
            String errorCode) {}

    /** The single exception an adapter may throw: transient, retriable. */
    static class TransientProviderError extends RuntimeException {
        TransientProviderError(Throwable cause) { super(cause); }
    }

    interface ChannelAdapter {
        DeliveryResult send(Message message);

        Provider provider();
    }

    // ====================================================================
    // Illustrative stub adapters — replace with the real implementations
    // ====================================================================

    /** Compliant: translates every vendor condition into the contract vocabulary. */
    static class EmailAdapterStub implements ChannelAdapter {
        @Override
        public DeliveryResult send(Message message) {
            if (!message.recipient().contains("@")) {
                return new DeliveryResult(false, null, FailureKind.PERMANENT, "INVALID_ADDRESS");
            }
            if (message.body().length() > 10_000) {
                throw new TransientProviderError(new IllegalStateException("payload too large"));
            }
            return new DeliveryResult(true, "sg_" + Math.abs(message.hashCode()), null, null);
        }

        @Override
        public Provider provider() { return Provider.SENDGRID; }
    }

    /** Compliant: FCM tokens may be stale; that is a decisive PERMANENT failure. */
    static class PushAdapterStub implements ChannelAdapter {
        @Override
        public DeliveryResult send(Message message) {
            if (message.recipient().isBlank()) {
                return new DeliveryResult(false, null, FailureKind.PERMANENT, "INVALID_TOKEN");
            }
            return new DeliveryResult(true, "fcm_" + Math.abs(message.hashCode()), null, null);
        }

        @Override
        public Provider provider() { return Provider.FCM; }
    }

    /** Compliant: normalizes rather than strengthening the precondition. */
    static class SmsAdapterStub implements ChannelAdapter {
        @Override
        public DeliveryResult send(Message message) {
            String normalized = message.recipient().startsWith("+")
                    ? message.recipient()
                    : "+1" + message.recipient().replaceAll("\\D", "");
            if (normalized.length() < 12) {
                return new DeliveryResult(false, null, FailureKind.PERMANENT, "INVALID_PHONE");
            }
            return new DeliveryResult(true, "tw_" + Math.abs(message.hashCode()), null, null);
        }

        @Override
        public Provider provider() { return Provider.TWILIO; }
    }

    /**
     * Deliberately LSP-violating adapter (used in the meta-tests below):
     * returns null when the vendor is degraded, throws IllegalArgumentException
     * on a precondition the interface already satisfies, and returns unclassified
     * rejections.
     */
    static class BrokenSmsAdapter implements ChannelAdapter {
        @Override
        public DeliveryResult send(Message message) {
            if (!message.recipient().matches("^\\+\\d{10,15}$")) {
                throw new IllegalArgumentException("phone must be E.164");
            }
            if (twilioDegraded) {
                return null;
            }
            return new DeliveryResult(false, null, null, "UNKNOWN");
        }

        boolean twilioDegraded = false;

        @Override
        public Provider provider() { return Provider.TWILIO; }
    }

    // ====================================================================
    // The LSP verifier — pure functions, reusable outside tests as well
    // (e.g., a startup self-check that sweeps the ProviderRouter wiring)
    // ====================================================================

    static final class AdapterLspVerifier {

        private AdapterLspVerifier() {}

        /** @return every contract violation found, empty when fully compliant. */
        static List<String> violations(ChannelAdapter adapter) {
            List<String> problems = new ArrayList<>();

            checkProvider(adapter, problems);

            Message valid = new Message(Channel.EMAIL, "user@example.com", "Hi", "body");
            checkSendResult(adapter, valid, "valid message", problems);

            Message invalidRecipient =
                    new Message(Channel.EMAIL, "not-an-address", "Hi", "body");
            checkInvalidInput(adapter, invalidRecipient, problems);

            checkDeterminism(adapter, invalidRecipient, problems);

            return problems;
        }

        private static void checkProvider(ChannelAdapter adapter, List<String> problems) {
            try {
                if (adapter.provider() == null) {
                    problems.add("provider() returned null");
                }
            } catch (RuntimeException e) {
                problems.add("provider() threw " + e.getClass().getSimpleName());
            }
        }

        /**
         * Any single call must either (a) return a non-null, well-formed result,
         * or (b) throw TransientProviderError. Anything else is a violation,
         * because the caller was written against the base contract only.
         */
        private static void checkSendResult(
                ChannelAdapter adapter, Message message, String label, List<String> problems) {
            DeliveryResult result;
            try {
                result = adapter.send(message);
            } catch (TransientProviderError e) {
                return; // permitted: caller retries with backoff
            } catch (RuntimeException e) {
                problems.add(label + ": threw non-transient "
                        + e.getClass().getSimpleName() + " (only TransientProviderError allowed)");
                return;
            }
            if (result == null) {
                problems.add(label + ": returned null");
                return;
            }
            if (result.accepted()) {
                if (result.providerMessageId() == null) {
                    problems.add(label + ": accepted without providerMessageId");
                }
                if (result.failure() != null) {
                    problems.add(label + ": accepted but also carries a failure classification");
                }
            } else {
                if (result.failure() != FailureKind.PERMANENT) {
                    problems.add(label + ": rejected without PERMANENT classification");
                }
                if (result.errorCode() == null) {
                    problems.add(label + ": rejected without an errorCode");
                }
            }
        }

        /**
         * Inputs the base contract deems valid must not be rejected with an
         * exception — a subtype may not strengthen preconditions. A graceful,
         * classified rejection is fine; blowing up is not.
         */
        private static void checkInvalidInput(
                ChannelAdapter adapter, Message message, List<String> problems) {
            try {
                DeliveryResult result = adapter.send(message);
                if (result == null) {
                    problems.add("invalid-recipient input: returned null");
                }
            } catch (TransientProviderError e) {
                // permitted
            } catch (RuntimeException e) {
                problems.add("invalid-recipient input: threw "
                        + e.getClass().getSimpleName()
                        + " — strengthen preconditions (should return a PERMANENT result)");
            }
        }

        /**
         * Rejection must be decisive: the same out-of-contract-for-this-endpoint
         * input classifies identically on every call, otherwise the caller's
         * suppress-once semantics (PERMANENT → suppression list) breaks.
         */
        private static void checkDeterminism(
                ChannelAdapter adapter, Message message, List<String> problems) {
            try {
                DeliveryResult first = adapter.send(message);
                DeliveryResult second = adapter.send(message);
                if (first != null && second != null) {
                    boolean firstPermanent = first.accepted() ? false : first.failure() == FailureKind.PERMANENT;
                    boolean secondPermanent = second.accepted() ? false : second.failure() == FailureKind.PERMANENT;
                    if (firstPermanent != secondPermanent) {
                        problems.add("classification not decisive: PERMANENT="
                                + firstPermanent + " then PERMANENT=" + secondPermanent);
                    }
                }
            } catch (TransientProviderError e) {
                // permitted
            }
        }
    }

    // ====================================================================
    // Reusable contract test suite — extended once per implementation
    // ====================================================================

    public abstract static class AdapterContractTest {

        /** @return the adapter under test (constructed fresh is safest). */
        protected abstract ChannelAdapter adapter();

        @Test
        void providerIsAlwaysKnown() {
            assertNotNull(adapter().provider(), "provider() must never be null");
            assertEquals(adapter().provider(), adapter().provider(),
                    "provider() must be stable across calls");
        }

        @Test
        void validMessageNeverYieldsNull() {
            Message message = new Message(Channel.EMAIL, "user@example.com", "Hi", "body");
            DeliveryResult result = adapter().send(message);
            assertNotNull(result, "send() must never return null");
        }

        @Test
        void acceptedResultsCarryProviderMessageId() {
            Message message = new Message(Channel.EMAIL, "user@example.com", "Hi", "body");
            DeliveryResult result = adapter().send(message);
            if (result.accepted()) {
                assertNotNull(result.providerMessageId(),
                        "accepted=true requires a provider message id for DLR correlation");
                assertFalse(result.failure() != null,
                        "accepted=true must not also carry a failure classification");
            }
        }

        @Test
        void rejectedResultsAreDecisiveAndClassified() {
            Message message = new Message(Channel.EMAIL, "not-an-address", "Hi", "body");
            DeliveryResult result = adapter().send(message);
            if (result != null && !result.accepted()) {
                assertEquals(FailureKind.PERMANENT, result.failure(),
                        "rejections must be PERMANENT so the caller suppresses the endpoint");
                assertNotNull(result.errorCode(), "rejections must carry an errorCode");
            }
        }

        @Test
        void onlyTransientErrorsMayBeThrown() {
            Message message = new Message(Channel.EMAIL, "user@example.com", "Hi", "body");
            try {
                adapter().send(message);
            } catch (TransientProviderError e) {
                // permitted — the worker retries with backoff
            } catch (RuntimeException e) {
                assertFalse(true, "unexpected exception type: " + e.getClass().getName());
            }
        }

        @Test
        void fullContractSweep() {
            List<String> problems = AdapterLspVerifier.violations(adapter());
            assertTrue(problems.isEmpty(),
                    () -> adapter().getClass().getSimpleName() + " violates the LSP contract: "
                            + String.join("; ", problems));
        }
    }

    // One tiny subclass per implementation runs the whole suite for that adapter.

    public static class EmailAdapterContractTest extends AdapterContractTest {
        @Override protected ChannelAdapter adapter() { return new EmailAdapterStub(); }
    }

    public static class PushAdapterContractTest extends AdapterContractTest {
        @Override protected ChannelAdapter adapter() { return new PushAdapterStub(); }
    }

    public static class SmsAdapterContractTest extends AdapterContractTest {
        @Override protected ChannelAdapter adapter() { return new SmsAdapterStub(); }
    }

    // ====================================================================
    // Discovery sweep — covers whatever the ProviderRouter can be handed
    // ====================================================================

    /** Mirrors the ProviderRouter wiring in Main; keep in sync (or read config). */
    private static final Map<Channel, List<ChannelAdapter>> ALL_REGISTERED = Map.of(
            Channel.EMAIL, List.of(new EmailAdapterStub()),
            Channel.PUSH, List.of(new PushAdapterStub()),
            Channel.SMS, List.of(new SmsAdapterStub()));

    @Test
    void everyRegisteredAdapterSatisfiesTheLspContract() {
        Map<String, List<String>> failures = new LinkedHashMap<>();
        ALL_REGISTERED.values().stream()
                .flatMap(List::stream)
                .forEach(adapter -> {
                    List<String> problems = AdapterLspVerifier.violations(adapter);
                    if (!problems.isEmpty()) {
                        failures.put(adapter.getClass().getSimpleName(), problems);
                    }
                });
        assertTrue(failures.isEmpty(),
                () -> "LSP violations detected: " + failures);
    }

    // ====================================================================
    // Meta-tests — prove the sweep actually catches LSP violations
    // ====================================================================

    @Test
    void brokenAdapterIsDetectedByTheSweep() {
        BrokenSmsAdapter broken = new BrokenSmsAdapter();

        List<String> problems = AdapterLspVerifier.violations(broken);

        assertFalse(problems.isEmpty(), "the violating adapter must be flagged");
        Set<String> detected = Set.copyOf(problems);
        assertTrue(detected.stream().anyMatch(p -> p.contains("threw non-transient")),
                "strengthened precondition (IllegalArgumentException) must be flagged");
        assertTrue(detected.stream().anyMatch(p -> p.contains("rejected without PERMANENT")),
                "unclassified rejection must be flagged");
    }

    @Test
    void degradedVendorReturningNullIsDetected() {
        BrokenSmsAdapter broken = new BrokenSmsAdapter();
        broken.twilioDegraded = true;

        List<String> problems = AdapterLspVerifier.violations(broken);

        assertTrue(problems.stream().anyMatch(p -> p.contains("returned null")),
                "null returns (weakened postcondition) must be flagged");
    }
}
