// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.zip.CRC32C;

import io.grpc.Status;

import com.github.tacplusdev.stratum.model.chassis.diskstore.AppendLog;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoAppend;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoReplayEntry;
import com.github.tacplusdev.stratum.model.types.sys.spec.Spec.Durability;

/**
 * One tenant's ordered Apply journal on an exclusively attached local volume.
 * AppendLog forces one complete line per Apply. The checksum covers the generated
 * protobuf, including its sequence. No snapshot or segment retirement yet. One
 * that is added must keep the latest PUT of the store's clock floor
 * ({@code RecordStore.CLOCK_FLOOR_TYPE}) with its {@code deleted_at_ms}, or a row
 * hidden before a restart can come back (stratum#89, D5).
 */
final class LocalRedoLog implements RedoLog, AutoCloseable {
    static final String JOURNAL = "stratum.log";
    private static final String LOCK = "stratum.lock";
    // Closing a second descriptor can release this process's lock on Unix.
    private static final Set<Path> OPEN = new HashSet<>();

    private final Path volume;
    private final BiConsumer<Path, byte[]> appendLine;
    private final FileLock lock;
    private final Object journalKey;
    private final Object ownerKey;
    private long next;
    private boolean failed;

    LocalRedoLog(Path dir) throws IOException {
        this(dir, (base, frame) -> AppendLog.append(base, JOURNAL, frame, 0600));
    }

    LocalRedoLog(Path dir, BiConsumer<Path, byte[]> appendLine) throws IOException {
        this.appendLine = appendLine;
        volume = dir.toRealPath();
        synchronized (OPEN) {
            if (!OPEN.add(volume)) {
                throw new IOException("tenant volume is already open");
            }
        }
        FileChannel owner = null;
        try {
            Path marker = volume.resolve(LOCK);
            owner = FileChannel.open(marker, StandardOpenOption.WRITE, StandardOpenOption.CREATE, LinkOption.NOFOLLOW_LINKS);
            lock = owner.tryLock();
            if (lock == null) {
                throw new IOException("tenant volume is already locked");
            }
            ownerKey = fileKey(LOCK);
            if (owner.size() > 1) {
                throw new IOException("tenant journal requires recovery after an uncertain append");
            }
            // A crash before the header has been forced must not leave a
            // brand-new volume indistinguishable from a missing journal.
            boolean fresh = owner.size() == 0;
            Path journal = volume.resolve(JOURNAL);
            if (fresh) {
                // A lost pending marker must never make an existing log look new.
                // Interrupted initialization leaves at most the one-byte header.
                if (Files.notExists(journal, LinkOption.NOFOLLOW_LINKS)) {
                    AppendLog.append(volume, JOURNAL, new byte[0], 0600);
                } else if (!Files.isRegularFile(journal, LinkOption.NOFOLLOW_LINKS) || Files.size(journal) > 1) {
                    throw new IOException("unstamped tenant journal requires recovery");
                } else if (Files.size(journal) == 0) {
                    AppendLog.append(volume, JOURNAL, new byte[0], 0600);
                }
            }
            // AppendLog forces file contents but directory sync is best effort.
            try (FileChannel directory = FileChannel.open(volume)) {
                directory.force(true);
            }
            journalKey = fileKey(JOURNAL);
            if (fresh) {
                if (owner.write(ByteBuffer.wrap(new byte[]{1})) != 1) {
                    throw new IOException("could not stamp the tenant volume");
                }
            }
            owner.force(true);
        } catch (IOException | RuntimeException e) {
            try {
                if (owner != null) {
                    owner.close();
                }
            } finally {
                synchronized (OPEN) {
                    OPEN.remove(volume);
                }
            }
            throw e;
        }
    }

    LocalRecordIndex newIndex(RecordTypes types) {
        return new LocalRecordIndex(volume.resolve("index"), types);
    }

    private Object fileKey(String name) throws IOException {
        BasicFileAttributes a = Files.readAttributes(volume.resolve(name), BasicFileAttributes.class,
                LinkOption.NOFOLLOW_LINKS);
        if (!a.isRegularFile() || a.fileKey() == null) {
            throw new IOException("cannot identify tenant journal file");
        }
        return a.fileKey();
    }

    private void requireOwner() throws IOException {
        if (failed || !lock.isValid() || !ownerKey.equals(fileKey(LOCK))
                || !journalKey.equals(fileKey(JOURNAL))) {
            throw new IOException("lost the tenant journal");
        }
    }

    @Override
    public synchronized CompletableFuture<Void> append(RedoAppend op) {
        try {
            requireOwner();
            if (op.getDurability() == Durability.DURABILITY_REMOTE) {
                throw Status.FAILED_PRECONDITION.withDescription("local journal has no second site").asRuntimeException();
            }
            if (next == 0 || op.getSeq() != next || op.getDurability() != Durability.DURABILITY_LOCAL) {
                throw new IllegalStateException("expected a local append at the next replayed sequence");
            }
            byte[] payload = op.toByteArray();
            CRC32C crc = new CRC32C();
            crc.update(payload);
            byte[] frame = ByteBuffer.allocate(Integer.BYTES + payload.length)
                    .putInt((int) crc.getValue()).put(payload).array();
            // Mark the volume before the journal write. A failed force can leave a
            // complete readable line even in a different JVM, and the failure can
            // also prevent us from recording an error after the fact.
            failed = true;
            FileChannel owner = lock.channel();
            if (owner.write(ByteBuffer.wrap(new byte[]{1}), 1) != 1) {
                throw new IOException("could not mark the tenant journal pending");
            }
            owner.force(true);
            appendLine.accept(volume, Base64.getEncoder().encode(frame));
            owner.truncate(1);
            owner.force(true);
            failed = false;
            requireOwner();
            next++;
            return CompletableFuture.completedFuture(null);
        } catch (IOException | RuntimeException e) {
            next = 0;
            return CompletableFuture.failedFuture(e);
        }
    }

    @Override
    public synchronized void replay(String traceId, Consumer<RedoReplayEntry> entry) {
        next = 0;
        try {
            requireOwner();
            var lines = AppendLog.readLines(volume, JOURNAL);
            if (lines.isEmpty() || lines.get(0).length != 0) {
                throw new IOException("invalid tenant journal header");
            }
            // A corrupt later frame must not publish a valid-looking prefix
            // to the derived view. Retain only this recovery's verified batch.
            var verified = new ArrayList<RedoReplayEntry>(lines.size() - 1);
            for (int i = 1; i < lines.size(); i++) {
                byte[] frame = Base64.getDecoder().decode(lines.get(i));
                ByteBuffer payload = ByteBuffer.wrap(frame);
                int expected = payload.getInt();
                CRC32C crc = new CRC32C();
                crc.update(payload.duplicate());
                if ((int) crc.getValue() != expected) {
                    throw new IOException("tenant journal checksum mismatch at sequence " + i);
                }
                RedoAppend op = RedoAppend.parseFrom(payload);
                if (op.getSeq() != i || op.getDurability() != Durability.DURABILITY_LOCAL) {
                    throw new IOException("invalid tenant journal operation at sequence " + i);
                }
                verified.add(RedoReplayEntry.newBuilder().setSeq(i).addAllChanges(op.getChangesList()).build());
            }
            requireOwner();
            verified.forEach(entry);
            requireOwner();
            next = lines.size();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public synchronized void reset() {
        next = 0;
    }

    @Override
    public synchronized void close() {
        if (lock.channel().isOpen()) {
            try {
                lock.channel().close();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            } finally {
                synchronized (OPEN) {
                    OPEN.remove(volume);
                }
            }
        }
    }
}
