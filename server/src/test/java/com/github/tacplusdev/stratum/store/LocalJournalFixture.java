// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import java.io.IOException;
import java.nio.file.Path;

import com.github.tacplusdev.stratum.StratumRecordTypes;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoAppend;

/** Opens the package-private journal for the generated RPC tests. */
public final class LocalJournalFixture {
    private LocalJournalFixture() {}

    public static RedoLog open(Path volume) throws IOException {
        return new LocalRedoLog(volume);
    }

    public static void appendDelete(RecordStore store, RedoLog journal, String id, long revision) {
        var delete = RecordStoreTest.deleteChange(id, revision);
        var local = new StratumRecordTypes().byName(delete.getRecordType()).durability();
        journal.append(RedoAppend.newBuilder().setSeq(store.nextSeq()).setDurability(local)
                .addChanges(delete).build()).join();
    }
}
