// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import java.util.List;

import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoReplayEntry;

/**
 * Rows the store holds outside its record maps: entries a tier took out of a
 * map ({@link RecordStore#moveToTier}) that are still the store's, still in the
 * redo log and still the answer to a write's condition and a point read. The
 * accounting tier is the one there is (stratum#24, {@link AccountingTier}).
 *
 * <p>Everything but {@link #replay} is called on the sequencer with the entry
 * locked.
 */
public interface Tier {

    /** A tier that holds nothing. */
    Tier NONE = new Tier() {
        @Override
        public RecordStore.Stored row(RecordType type, String mapKey) {
            return null;
        }

        @Override
        public void moved(RecordType type, List<Moved> rows) {
            throw new IllegalStateException("no tier holds " + type.fullName());
        }

        @Override
        public void deleted(RecordType type, String mapKey) {
        }

        @Override
        public Replay replay() {
            return null;
        }
    };

    /** One row moved out of its map: its key, row and revision. */
    record Moved(String mapKey, RecordStore.Stored stored) { }

    /** The row and revision of the entry, when this tier holds it; null otherwise. */
    RecordStore.Stored row(RecordType type, String mapKey);

    /**
     * Takes rows the store is about to drop from their map. They are the tier's
     * from here on; the map drops them after this returns.
     */
    void moved(RecordType type, List<Moved> rows);

    /** The store applied a delete of the entry: the tier no longer holds it. */
    void deleted(RecordType type, String mapKey);

    /**
     * A replay of the log begins on this member (it is, or has just become, the
     * sequencer): what the tier rebuilds itself from, or null when it keeps
     * what it holds.
     */
    Replay replay();

    /** What a tier sees of one replay. */
    interface Replay {
        /** Every entry of the log, snapshot then tail, before the store applies it. */
        void entry(RedoReplayEntry e);

        /**
         * The replay has been applied to the maps: every live row the log holds
         * that is not in its map is the tier's.
         */
        void end();
    }
}
