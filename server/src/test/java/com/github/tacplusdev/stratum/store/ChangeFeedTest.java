// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Iterator;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;

/** A watch subscribes only in the generation its snapshot was read in. */
class ChangeFeedTest {

    private static final String TYPE = "letsencrypt.LetsEncryptCert";

    private static ChangeFeed.Committed add(long revision) {
        return new ChangeFeed.Committed(List.of(
                new ChangeFeed.Change(TYPE, "k" + revision, ChangeFeed.Kind.ADD, "/tenants/t", new byte[0], revision)));
    }

    @Test
    @Timeout(10)
    void aWatchInTheCurrentGenerationSubscribes() {
        ChangeFeed feed = new ChangeFeed();
        Iterator<ChangeFeed.Change> watch = feed.watch(TYPE, null, feed.generation());
        feed.deliver(add(1));
        assertTrue(watch.hasNext());
        assertEquals(1, watch.next().revision);
    }

    @Test
    @Timeout(10)
    void endAllEndsOpenWatchesAndLaterSubscriptionsOfOlderSnapshots() {
        ChangeFeed feed = new ChangeFeed();
        long before = feed.generation();
        Iterator<ChangeFeed.Change> open = feed.watch(TYPE, null, before);
        feed.endAll("reset");
        assertEquals(before + 1, feed.generation());
        assertEquals(Status.Code.UNAVAILABLE,
                assertThrows(StatusRuntimeException.class, open::hasNext).getStatus().getCode());

        Iterator<ChangeFeed.Change> late = feed.watch(TYPE, null, before);
        feed.deliver(add(2));
        assertEquals(Status.Code.UNAVAILABLE,
                assertThrows(StatusRuntimeException.class, late::hasNext).getStatus().getCode());
        assertEquals(0, feed.watchers());
    }
}
