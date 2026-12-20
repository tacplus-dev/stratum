// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.hazelcast;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.hazelcast.config.Config;
import com.hazelcast.config.MapConfig;

import com.github.tacplusdev.stratum.StratumRecordTypes;
import com.github.tacplusdev.stratum.store.RecordStore;

/**
 * Every read of a row or of the store's place goes to the partition's owner. A watch's snapshot revision is the
 * last applied revision in stratum.meta, read before its scan, and every write sets its rows before it sets that
 * revision (RecordStore.watchRevision): a fresh read of the revision followed by a stale read of a row would
 * leave a change out of the snapshot and below its revision. So no row map, and not stratum.meta, has a near
 * cache or reads backup data.
 */
class StratumMapConfigTest {

    @Test
    void noRowMapAndNotTheStoresPlaceIsReadFromANearCacheOrABackup() {
        Config cfg = StratumMapConfig.build("acme0001",
                MemberNetwork.alone(new InetSocketAddress("127.0.0.1", 5701)), 1, null);
        List<String> maps = new ArrayList<>(StratumRecordTypes.mapNames());
        maps.addAll(List.of(RecordStore.REVISIONS_MAP, RecordStore.DELETED_AT_MAP, RecordStore.META_MAP));
        for (String name : maps) {
            MapConfig m = cfg.getMapConfigs().get(name);
            assertNotNull(m, name + " is configured");
            assertNull(m.getNearCacheConfig(), name + " has no near cache");
            assertFalse(m.isReadBackupData(), name + " reads only its owner's data");
            assertEquals(0, m.getAsyncBackupCount(), name + " has no asynchronous backup");
        }
    }
}
