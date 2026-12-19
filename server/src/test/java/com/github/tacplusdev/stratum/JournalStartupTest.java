// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.github.tacplusdev.stratum.model.types.services.stratum.Helpers;
import com.github.tacplusdev.stratum.model.types.services.stratum.Stratum;
import com.github.tacplusdev.stratum.model.types.sys.errors.ProtoException;
import com.github.tacplusdev.stratum.store.MemberJournal;

/**
 * Each member persists only to the journal on its own volume (stratum#87): its
 * start refuses without local_journal, before anything else, and refuses a
 * disk_dir that is not an existing absolute directory or is already open. What
 * the members do over their journals is store/ReplicatedJournalTest's.
 */
class JournalStartupTest {

    private static final Stratum.Config BASE = Stratum.Config.newBuilder()
            .setWriteAckTimeoutMs(750).setHazelcastMemoryMb(512).build();

    @TempDir
    Path volume;

    /** A typed config naming {@code dir}, every required LocalJournal field set. */
    static Stratum.Config journal(String dir) {
        return Helpers.configDefaults(BASE.toBuilder().setLocalJournal(Stratum.LocalJournal.newBuilder()
                .setDiskDir(dir).setMaxLineBytes(8192).setMaxCheckpointBytes(65536)).build()).build();
    }

    @Test
    void startWithoutALocalJournalIsRefusedFirst() {
        // No ServiceManager: the refusal comes before the tenant's identity is looked up.
        var handler = new StratumHandler(null);
        var cfg = Helpers.configDefaults(BASE).build();
        Helpers.validateConfig(cfg);
        var refused = assertThrows(IllegalStateException.class, () -> handler.handleConfig(cfg));
        assertEquals("local_journal is required: Stratum persists its tenant only to a journal on each member's own"
                + " volume", refused.getMessage());
        assertThrows(IllegalStateException.class, handler::provideRecordPlane);
        var relative = assertThrows(IllegalStateException.class, () -> handler.handleConfig(journal("relative")));
        assertEquals("local_journal.disk_dir must be an absolute directory, not \"relative\"", relative.getMessage());
    }

    @Test
    void theJournalIsAnExistingAbsoluteDirectoryOpenOnce() throws Exception {
        for (String dir : List.of("", "relative/journal")) {
            var refused = assertThrows(IllegalStateException.class,
                    () -> StratumHandler.openJournal(journal(dir), "acme0001"));
            assertEquals("local_journal.disk_dir must be an absolute directory, not \"" + dir + "\"",
                    refused.getMessage());
        }
        assertThrows(UncheckedIOException.class,
                () -> StratumHandler.openJournal(journal(volume.resolve("absent").toString()), "acme0001"));
        try (MemberJournal open = StratumHandler.openJournal(journal(volume.toString()), "acme0001")) {
            assertThrows(UncheckedIOException.class,
                    () -> StratumHandler.openJournal(journal(volume.toString()), "acme0001"));
        }
        var foreign = assertThrows(UncheckedIOException.class,
                () -> StratumHandler.openJournal(journal(volume.toString()), "other002"));
        assertTrue(foreign.getMessage().contains("belongs to tenant acme0001"), foreign.getMessage());
    }

    @Test
    void theConfigCarriesTheJournalWithTwoDurableCopiesByDefault() {
        var environment = Helpers.configFromEnvVar(Map.of()).build();
        var cfg = Helpers.mergeConfig(environment, journal("/var/lib/stratum/journal")).build();
        Helpers.validateConfig(cfg);
        assertEquals("/var/lib/stratum/journal", cfg.getLocalJournal().getDiskDir());
        assertEquals(2, cfg.getLocalJournal().getMinDurableCopies());
        var empty = Helpers.configDefaults(BASE.toBuilder()
                .setLocalJournal(Stratum.LocalJournal.getDefaultInstance()).build()).build();
        assertThrows(ProtoException.class, () -> Helpers.validateConfig(empty));
        var none = journal("/j").toBuilder();
        none.getLocalJournalBuilder().setMinDurableCopies(0);
        assertThrows(ProtoException.class, () -> Helpers.validateConfig(none.build()));
    }
}
