// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum;

import static org.junit.jupiter.api.Assertions.assertEquals;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * The keeper's {@value StratumHandler#REIGN_HEALTH_SERVICE} reports (stratum#102):
 * the first reading and every change are published, and a reading or a publish
 * that throws never escapes, so the keeper that calls it keeps reigning.
 */
class ReignReadinessTest {

    @Test
    void theFirstReadingAndEveryChangeArePublished() {
        AtomicBoolean ready = new AtomicBoolean(false);
        List<Boolean> published = new ArrayList<>();
        var readiness = new StratumHandler.ReignReadiness(ready::get, published::add);
        readiness.report();
        readiness.report();
        ready.set(true);
        readiness.report();
        readiness.report();
        ready.set(false);
        readiness.report();
        assertEquals(List.of(false, true, false), published);
    }

    @Test
    void aReadingThatThrowsIsReportedNotReady() {
        AtomicBoolean ready = new AtomicBoolean(true);
        AtomicBoolean fail = new AtomicBoolean(false);
        List<Boolean> published = new ArrayList<>();
        var readiness = new StratumHandler.ReignReadiness(() -> {
            if (fail.get()) {
                throw new IllegalStateException("Hazelcast instance is not active");
            }
            return ready.get();
        }, published::add);
        readiness.report();
        fail.set(true);
        readiness.report();
        assertEquals(List.of(true, false), published);
    }

    @Test
    void aPublishThatThrowsIsRetriedAtTheNextReport() {
        AtomicInteger refusals = new AtomicInteger(1);
        List<Boolean> published = new ArrayList<>();
        var readiness = new StratumHandler.ReignReadiness(() -> true, serving -> {
            if (refusals.getAndDecrement() > 0) {
                throw new IllegalStateException("health manager not built yet");
            }
            published.add(serving);
        });
        readiness.report();
        readiness.report();
        readiness.report();
        assertEquals(List.of(true), published);
    }
}
