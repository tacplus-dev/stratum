// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.github.tacplusdev.stratum.model.chassis.diskstore.AppendLog;
import com.github.tacplusdev.stratum.model.chassis.diskstore.DiskStoreException;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoAppend;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoChange;
import com.github.tacplusdev.stratum.model.types.sys.spec.Spec.Durability;

class LocalRedoLogTest {
    @TempDir Path volume;

    private static RedoAppend op(long seq) {
        return RedoAppend.newBuilder().setSeq(seq).setDurability(Durability.DURABILITY_LOCAL)
                .addChanges(RedoChange.newBuilder().setRecordType("sample").setRevision(seq)).build();
    }

    private static List<Long> sequences(LocalRedoLog log) {
        List<Long> seq = new ArrayList<>();
        log.replay("", entry -> seq.add(entry.getSeq()));
        return seq;
    }

    @Test
    void requiresExclusiveOwnershipAndACompleteReplay() throws Exception {
        LocalRedoLog first = new LocalRedoLog(volume);
        try (first) {
            assertThrows(IOException.class, () -> new LocalRedoLog(volume));
            assertThrows(CompletionException.class, () -> first.append(op(1)).join());
            assertEquals(List.of(), sequences(first));
            first.append(op(1)).join();
            assertThrows(CompletionException.class, () -> first.append(op(3)).join());
            assertThrows(CompletionException.class, () -> first.append(op(2)).join());
        }
        try (LocalRedoLog next = new LocalRedoLog(volume)) {
            assertEquals(List.of(1L), sequences(next));
            assertThrows(CompletionException.class, () -> first.append(op(2)).join());
            next.append(op(2)).join();
        }
    }

    @Test
    void refusesRemoteAndMemoryAppends() throws Exception {
        try (LocalRedoLog log = new LocalRedoLog(volume)) {
            for (Durability level : List.of(Durability.DURABILITY_MEMORY, Durability.DURABILITY_REMOTE)) {
                assertEquals(List.of(), sequences(log));
                RedoAppend request = op(1).toBuilder().setDurability(level).build();
                assertThrows(CompletionException.class, () -> log.append(request).join());
            }
            assertEquals(List.of(), sequences(log));
        }
    }

    @Test
    void tornTailIsNotJoinedToTheNextOperation() throws Exception {
        try (LocalRedoLog log = new LocalRedoLog(volume)) {
            sequences(log);
            log.append(op(1)).join();
        }
        Files.writeString(volume.resolve(LocalRedoLog.JOURNAL), "partial", StandardOpenOption.APPEND);
        try (LocalRedoLog log = new LocalRedoLog(volume)) {
            assertEquals(List.of(1L), sequences(log));
            log.append(op(2)).join();
            assertEquals(List.of(1L, 2L), sequences(log));
        }
    }

    @Test
    void corruptMiddleBlocksReplayAndAppend() throws Exception {
        try (LocalRedoLog log = new LocalRedoLog(volume)) {
            sequences(log);
            log.append(op(1)).join();
            log.append(op(2)).join();
            log.append(op(3)).join();
        }
        Path file = volume.resolve(LocalRedoLog.JOURNAL);
        List<String> lines = Files.readAllLines(file);
        String middle = lines.get(2);
        lines.set(2, (middle.startsWith("A") ? "B" : "A") + middle.substring(1));
        Files.write(file, lines);
        try (LocalRedoLog log = new LocalRedoLog(volume)) {
            List<Long> observed = new ArrayList<>();
            assertThrows(java.io.UncheckedIOException.class,
                    () -> log.replay("", e -> observed.add(e.getSeq())));
            assertEquals(List.of(), observed, "never publish a partial recovery view");
            assertThrows(CompletionException.class, () -> log.append(op(2)).join());
        }
    }

    @Test
    void replacedLockFileFencesTheOldWriter() throws Exception {
        try (LocalRedoLog log = new LocalRedoLog(volume)) {
            sequences(log);
            Path marker = volume.resolve("stratum.lock");
            Files.delete(marker);
            Files.createFile(marker);
            assertThrows(CompletionException.class, () -> log.append(op(1)).join());
            assertThrows(java.io.UncheckedIOException.class, () -> sequences(log));
        }
    }

    @Test
    void interruptedFirstOpenCanRetry() throws Exception {
        Files.createFile(volume.resolve("stratum.lock"));
        try (LocalRedoLog log = new LocalRedoLog(volume)) {
            assertEquals(List.of(), sequences(log));
            log.append(op(1)).join();
        }
    }

    @Test
    void interruptedHeaderCreationCanRetry() throws Exception {
        Files.createFile(volume.resolve("stratum.lock"));
        Files.createFile(volume.resolve(LocalRedoLog.JOURNAL));
        try (LocalRedoLog log = new LocalRedoLog(volume)) {
            assertEquals(List.of(), sequences(log));
            log.append(op(1)).join();
        }
    }

    @Test
    void failedForceWithCompleteLineCannotRearmOnReopen() throws Exception {
        try (LocalRedoLog log = new LocalRedoLog(volume)) {
            sequences(log);
            log.append(op(1)).join();
        }
        try (LocalRedoLog log = new LocalRedoLog(volume, (base, frame) -> {
            // Model the ambiguous case: the entire line is readable after an I/O error.
            AppendLog.append(base, LocalRedoLog.JOURNAL, frame, 0600);
            throw DiskStoreException.io("injected force failure");
        })) {
            assertEquals(List.of(1L), sequences(log));
            assertThrows(CompletionException.class, () -> log.append(op(2)).join());
            assertThrows(java.io.UncheckedIOException.class, () -> sequences(log));
        }
        assertEquals(3, AppendLog.readLines(volume, LocalRedoLog.JOURNAL).size());
        assertThrows(IOException.class, () -> new LocalRedoLog(volume));
        Files.delete(volume.resolve("stratum.lock"));
        assertThrows(IOException.class, () -> new LocalRedoLog(volume));
        // The failed open recreated the empty lock file. A retry must also fail.
        assertThrows(IOException.class, () -> new LocalRedoLog(volume));
    }

    @Test
    void interruptedAfterHeaderCanRetry() throws Exception {
        Files.createFile(volume.resolve("stratum.lock"));
        AppendLog.append(volume, LocalRedoLog.JOURNAL, new byte[0], 0600);
        try (LocalRedoLog log = new LocalRedoLog(volume)) {
            assertEquals(List.of(), sequences(log));
        }
    }

    @Test
    void missingJournalIsNotAFreshVolume() throws Exception {
        try (LocalRedoLog log = new LocalRedoLog(volume)) {
            sequences(log);
            log.append(op(1)).join();
            Files.delete(volume.resolve(LocalRedoLog.JOURNAL));
            assertThrows(CompletionException.class, () -> log.append(op(2)).join());
        }
        assertThrows(IOException.class, () -> new LocalRedoLog(volume));
    }
}
