// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import com.github.tacplusdev.stratum.model.types.services.stratum.Helpers;
import com.github.tacplusdev.stratum.model.types.services.stratum.Stratum;
import com.github.tacplusdev.stratum.model.types.sys.errors.ProtoException;
import com.github.tacplusdev.stratum.store.RecordStore;

/** The store clock's forward bound and catch-up rate are config (stratum#89, D5), validated, defaulting to the store's. */
class StoreClockConfigTest {

    @Test
    void theForwardBoundDefaultsToTheStoresAndIsValidated() {
        Stratum.Config cfg = Helpers.configDefaults(Stratum.Config.getDefaultInstance()).build();
        assertEquals(RecordStore.DEFAULT_CLOCK_MAX_FORWARD.toMillis(), cfg.getStoreClockMaxForwardMs());
        assertDoesNotThrow(() -> Helpers.validateConfig(cfg.toBuilder().setStoreClockMaxForwardMs(1000).build()));
        assertThrows(ProtoException.class,
                () -> Helpers.validateConfig(cfg.toBuilder().setStoreClockMaxForwardMs(999).build()));
    }

    @Test
    void theCatchUpRateDefaultsToTheStoresAndIsValidated() {
        Stratum.Config cfg = Helpers.configDefaults(Stratum.Config.getDefaultInstance()).build();
        assertEquals(RecordStore.DEFAULT_CLOCK_CATCH_UP_PERCENT, cfg.getStoreClockCatchUpPercent());
        assertThrows(ProtoException.class,
                () -> Helpers.validateConfig(cfg.toBuilder().setStoreClockCatchUpPercent(0).build()));
        assertDoesNotThrow(() -> Helpers.validateConfig(cfg.toBuilder().setStoreClockCatchUpPercent(1).build()));
        assertDoesNotThrow(() -> Helpers.validateConfig(cfg.toBuilder().setStoreClockCatchUpPercent(100).build()));
        assertThrows(ProtoException.class,
                () -> Helpers.validateConfig(cfg.toBuilder().setStoreClockCatchUpPercent(101).build()));
    }
}
