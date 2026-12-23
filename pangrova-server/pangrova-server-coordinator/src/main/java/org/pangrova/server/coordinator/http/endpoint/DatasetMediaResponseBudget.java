package org.pangrova.server.coordinator.http.endpoint;

import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.container.CompletionCallback;
import jakarta.ws.rs.container.ConnectionCallback;
import jakarta.ws.rs.core.Response;

import java.util.HashMap;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import java.util.function.BooleanSupplier;

/** Charges pending and undelivered Dataset media replies across the original Coordinator HTTP routes. */
final class DatasetMediaResponseBudget {
    private static final int TOTAL_BYTES = 16 * 1024 * 1024;
    private static final int TENANT_BYTES = 2 * 1024 * 1024;
    private static final int PART_OVERHEAD = 1024;
    private static final int TOO_MANY_REQUESTS = 429;

    private final int totalLimit;
    private final int tenantLimit;
    private final HashMap<String, Integer> tenantBytes = new HashMap<>();
    private int total;

    DatasetMediaResponseBudget() {
        this(TOTAL_BYTES, TENANT_BYTES);
    }

    DatasetMediaResponseBudget(int totalLimit, int tenantLimit) {
        if (tenantLimit <= 0 || totalLimit < tenantLimit) {
            throw new IllegalArgumentException("Invalid Dataset media response budgets");
        }
        this.totalLimit = totalLimit;
        this.tenantLimit = tenantLimit;
    }

    <T> void submit(String tenant, int bytes, int parts, AsyncResponse response,
            Function<BooleanSupplier, CompletionStage<T>> startRead, Function<T, Response> encode) {
        var reservation = reserve(tenant, bytes, parts);
        try {
            response.register((CompletionCallback) failure -> reservation.transportDone(),
                    (ConnectionCallback) disconnected -> reservation.transportDone());
            startRead.apply(reservation::transportStopped).whenComplete(
                    (result, failure) -> settle(response, reservation, result, failure, encode));
        } catch (RuntimeException | Error failure) {
            reservation.readDone();
            reservation.transportDone();
            throw failure;
        }
    }

    private static <T> void settle(AsyncResponse response, Reservation reservation, T result,
            Throwable failure, Function<T, Response> encode) {
        try {
            if (reservation.transportStopped()) return;
            boolean resumed = failure == null ? response.resume(encode.apply(result))
                    : response.resume(failure instanceof CompletionException && failure.getCause() != null
                            ? failure.getCause() : failure);
            if (!resumed) reservation.transportDone();
        } catch (RuntimeException encodingFailure) {
            try {
                if (!response.resume(encodingFailure)) reservation.transportDone();
            } catch (RuntimeException | Error transportFailure) {
                reservation.transportDone();
                throw transportFailure;
            }
        } catch (Error fatal) {
            reservation.transportDone();
            throw fatal;
        } finally {
            reservation.readDone();
        }
    }

    synchronized Reservation reserve(String tenant, int bytes, int parts) {
        if (tenant == null || tenant.isBlank() || bytes <= 0 || parts <= 0) {
            throw new IllegalArgumentException("Invalid Dataset media response charge");
        }
        int charge = Math.addExact(bytes, Math.multiplyExact(parts, PART_OVERHEAD));
        int current = tenantBytes.getOrDefault(tenant, 0);
        if (charge > totalLimit - total || charge > tenantLimit - current) {
            throw new WebApplicationException(Response.status(TOO_MANY_REQUESTS).header("Retry-After", 1)
                    .header("Cache-Control", "no-store")
                    .entity("Retained Dataset media response budget exhausted").build());
        }
        total += charge;
        tenantBytes.put(tenant, current + charge);
        return new Reservation(tenant, charge);
    }

    final class Reservation {
        private final String tenant;
        private final int charge;
        private boolean readDone;
        private boolean transportDone;

        private Reservation(String tenant, int charge) {
            this.tenant = tenant;
            this.charge = charge;
        }

        void readDone() {
            settle(true);
        }

        void transportDone() {
            settle(false);
        }

        boolean transportStopped() {
            synchronized (DatasetMediaResponseBudget.this) {
                return transportDone;
            }
        }

        private void settle(boolean read) {
            synchronized (DatasetMediaResponseBudget.this) {
                if ((read && readDone) || (!read && transportDone)) return;
                if (read) readDone = true;
                else transportDone = true;
                if (readDone && transportDone) {
                    total -= charge;
                    tenantBytes.compute(tenant, (key, previous) -> previous == charge ? null : previous - charge);
                }
            }
        }
    }
}
