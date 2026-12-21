// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.BiConsumer;
import java.util.stream.Stream;
import java.util.zip.CRC32C;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.github.tacplusdev.stratum.model.chassis.diskstore.AppendLog;
import com.github.tacplusdev.stratum.model.chassis.diskstore.DiskStoreException;
import com.github.tacplusdev.stratum.model.chassis.diskstore.FsUtil;
import com.github.tacplusdev.stratum.model.chassis.diskstore.Snapshot;
import com.github.tacplusdev.stratum.model.types.services.stratum.Helpers;
import com.github.tacplusdev.stratum.model.types.services.stratum.Stratum.JournalBaseline;
import com.github.tacplusdev.stratum.model.types.services.stratum.Stratum.JournalLine;
import com.github.tacplusdev.stratum.model.types.services.stratum.Stratum.JournalPromise;
import com.github.tacplusdev.stratum.model.types.services.stratum.Stratum.JournalTenant;
import com.github.tacplusdev.stratum.model.types.sys.errors.ProtoException;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoAppend;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoChange;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoOp;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoReplayEntry;

/**
 * One member's journal on its own claim (stratum#87, docs/DURABILITY.md): a
 * baseline (the tenant's whole logged state at a seq, written at the start of a
 * reign) and the tail of lines after it, one per Apply, plus the highest reign
 * this journal has promised. {@link ReplicatedJournal} drives it; every byte goes
 * through the generated diskstore ({@link AppendLog}, strict {@link Snapshot})
 * and the generated JSON helpers.
 *
 * <p>Files in the claim's directory: {@value #TENANT} (the tenant the volume
 * belongs to), {@value #LOCK} (held for the process's life), {@value #PROMISE},
 * {@value #BASELINE} and {@code stratum.<epoch>.<seq>.log}, the tail of that
 * baseline, whose first line is a header.
 *
 * <p>A crash mid-append leaves an unterminated fragment, which the generated
 * reader drops: opening never fails on it. A journal that fails verification
 * (a bad checksum, an invalid line, a sequence gap) is moved aside, kept for
 * inspection, and the member starts uninitialized: it counts as a lost claim and
 * is re-based by the next reign. Its promise is kept.
 *
 * <p>Every file operation, reads included, runs on the journal's own thread,
 * which nothing interrupts, and callers wait for it without being interruptible
 * (their interrupt is kept): an interrupt during a {@link FileChannel} read,
 * write or force closes the channel, which would fail an append or a reign, or
 * make a healthy journal read as damaged and be moved aside. Callers include
 * the keeper thread, which shutdown interrupts, and the member's executor
 * threads (tacplus-dev/tacplus#1295, interruptible journal I/O).
 *
 * <p>Readiness (stratum#102): the journal is {@link #ready} once the sequencer
 * has told it ({@link #reigned}) that the reign whose baseline it holds is
 * complete, and stops being ready at the first append that fails or is refused,
 * a promise of a newer reign, the install of another baseline, or close.
 */
public final class MemberJournal implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(MemberJournal.class);

    static final String TENANT = "stratum.tenant";
    static final String LOCK = "stratum.lock";
    static final String PROMISE = "stratum.promise";
    static final String BASELINE = "stratum.baseline";
    private static final String TAIL_PREFIX = "stratum.";
    private static final String TAIL_SUFFIX = ".log";
    private static final String DAMAGED = ".damaged-";
    /** A file is read into one array: the JDK's limit, less headroom. */
    private static final int MAX_FILE_BYTES = Integer.MAX_VALUE - 8;
    // Closing a second descriptor can release this process's lock on Unix.
    private static final Set<Path> OPEN = new HashSet<>();

    /**
     * What a journal reports in a reign's promise round; {@code damaged}: a
     * journal was moved aside here, so this one may have held writes it lost.
     */
    public record Status(boolean accepted, long promised, long epoch, long lastSeq, boolean initialized,
                         boolean damaged) implements Serializable {
    }

    /** A reign the sequencer completed, and the cluster's members (their UUIDs) when it started. */
    public record Reign(long epoch, Set<String> members) {
        static final Reign NONE = new Reign(0, Set.of());
    }

    private final Path dir;
    private final int maxLineBytes;
    private final BiConsumer<Path, String> appendLine;
    private final FileChannel lockChannel;
    private final FileLock lock;

    // Guarded by this.
    private long promised;
    private long epoch;
    private long baseSeq;
    private long lastSeq;
    private boolean initialized;
    /** Whether a journal was ever moved aside here (its files are kept): it may have held writes. */
    private boolean damaged;
    /** Set when an append or a baseline failed: what is on disk is uncertain until it is read again. */
    private boolean uncertain;
    private List<RedoReplayEntry> readCache;
    private String installId;
    private List<RedoChange> installing;
    /**
     * The completed reign whose baseline this journal holds, with every line since, and its members as the
     * sequencer sent them; {@link Reign#NONE} for none. Written under the lock, read without it ({@link #completed}).
     */
    private volatile Reign completed = Reign.NONE;

    /** Runs every file operation; never interrupted, and stopped with {@code shutdown()}, never {@code shutdownNow()}. */
    private final ExecutorService io = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "stratum-journal-io");
        t.setDaemon(true);
        return t;
    });

    private MemberJournal(Path dir, int maxLineBytes, BiConsumer<Path, String> appendLine,
                          FileChannel lockChannel, FileLock lock) {
        this.dir = dir;
        this.maxLineBytes = maxLineBytes;
        this.appendLine = appendLine;
        this.lockChannel = lockChannel;
        this.lock = lock;
    }

    /**
     * Opens the journal in {@code dir}, an existing directory on this member's
     * own volume, for {@code tenant}: locks it, stamps a fresh volume with the
     * tenant and refuses one stamped for another, or one holding a journal but no
     * stamp.
     */
    public static MemberJournal open(Path dir, String tenant, int maxLineBytes) throws IOException {
        return open(dir, tenant, maxLineBytes, (base, tail) -> { });
    }

    /** {@link #open}, with {@code beforeAppend} run before each line is written (tests fail it). */
    static MemberJournal open(Path dir, String tenant, int maxLineBytes, BiConsumer<Path, String> beforeAppend)
            throws IOException {
        if (tenant == null || tenant.isEmpty()) {
            throw new IOException("no tenant to bind the journal to");
        }
        if (maxLineBytes < 1) {
            throw new IOException("max_line_bytes must be positive");
        }
        Path real = dir.toRealPath();
        synchronized (OPEN) {
            if (!OPEN.add(real)) {
                throw new IOException("member journal " + real + " is already open");
            }
        }
        FileChannel channel = null;
        try {
            channel = FileChannel.open(real.resolve(LOCK), StandardOpenOption.WRITE, StandardOpenOption.CREATE,
                    LinkOption.NOFOLLOW_LINKS);
            FileLock held = channel.tryLock();
            if (held == null) {
                throw new IOException("member journal " + real + " is locked by another process");
            }
            MemberJournal j = new MemberJournal(real, maxLineBytes, beforeAppend, channel, held);
            try {
                j.onIo(() -> {
                    j.bindTenant(tenant);
                    j.readPromise();
                    j.load();
                    return null;
                });
            } catch (IOException | RuntimeException e) {
                j.io.shutdown();
                throw e;
            }
            return j;
        } catch (IOException | RuntimeException e) {
            try {
                if (channel != null) {
                    channel.close();
                }
            } finally {
                synchronized (OPEN) {
                    OPEN.remove(real);
                }
            }
            throw e;
        }
    }

    private void bindTenant(String tenant) throws IOException {
        Path stamp = dir.resolve(TENANT);
        if (Files.exists(stamp, LinkOption.NOFOLLOW_LINKS)) {
            JournalTenant owner;
            try {
                owner = Helpers.journalTenantFromJson(text(Snapshot.readStrict(stamp, MAX_FILE_BYTES)));
                Helpers.validateJournalTenant(owner);
            } catch (ProtoException | DiskStoreException e) {
                throw new IOException("member journal tenant stamp is unreadable: " + e.getMessage(), e);
            }
            if (!owner.getTenant().equals(tenant)) {
                throw new IOException("member journal belongs to tenant " + owner.getTenant() + ", not " + tenant);
            }
            return;
        }
        if (Files.exists(dir.resolve(BASELINE), LinkOption.NOFOLLOW_LINKS) || !tails().isEmpty()) {
            throw new IOException("member journal holds a journal but names no tenant");
        }
        write(TENANT, json(() -> Helpers.journalTenantToJson(JournalTenant.newBuilder().setTenant(tenant).build())));
    }

    private void readPromise() throws IOException {
        Path p = dir.resolve(PROMISE);
        if (!Files.exists(p, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        try {
            JournalPromise read = Helpers.journalPromiseFromJson(text(Snapshot.readStrict(p, MAX_FILE_BYTES)));
            Helpers.validateJournalPromise(read);
            promised = read.getEpoch();
        } catch (ProtoException | DiskStoreException e) {
            // A promise that cannot be read cannot be honoured: refuse to start.
            throw new IOException("member journal promise is unreadable: " + e.getMessage(), e);
        }
    }

    /** Reads and verifies the baseline and its tail; a journal that fails is moved aside. */
    private void load() {
        readCache = null;
        uncertain = false;
        try {
            damaged = hasDamaged();
            List<RedoReplayEntry> verified = read();
            initialized = Files.exists(dir.resolve(BASELINE), LinkOption.NOFOLLOW_LINKS);
            if (!initialized) {
                epoch = 0;
                baseSeq = 0;
                lastSeq = 0;
            }
            readCache = verified;
            removeOtherTails(initialized ? tailName(epoch, baseSeq) : null);
        } catch (IOException | ProtoException | DiskStoreException | IllegalArgumentException e) {
            quarantine(e);
        }
    }

    /** Baseline entries (one per change, at the baseline's seq) and then the tail's, verified. */
    private List<RedoReplayEntry> read() throws IOException {
        Path b = dir.resolve(BASELINE);
        if (!Files.exists(b, LinkOption.NOFOLLOW_LINKS)) {
            if (!tails().isEmpty()) {
                throw new IOException("a journal tail with no baseline");
            }
            return List.of();
        }
        JournalBaseline baseline = Helpers.journalBaselineFromJson(text(Snapshot.readStrict(b, MAX_FILE_BYTES)));
        Helpers.validateJournalBaseline(baseline);
        if (baseline.getEpoch() < 1) {
            throw new IOException("a baseline with no reign");
        }
        List<RedoReplayEntry> out = new ArrayList<>(baseline.getChangesCount() + 1);
        // The baseline's seq even when it holds no row.
        out.add(RedoReplayEntry.newBuilder().setSeq(baseline.getSeq()).setFromSnapshot(true).build());
        for (RedoChange c : baseline.getChangesList()) {
            out.add(RedoReplayEntry.newBuilder().setSeq(baseline.getSeq()).setFromSnapshot(true).addChanges(c).build());
        }
        String tail = tailName(baseline.getEpoch(), baseline.getSeq());
        long last = baseline.getSeq();
        if (Files.exists(dir.resolve(tail), LinkOption.NOFOLLOW_LINKS)) {
            List<byte[]> lines = new ArrayList<>();
            // The format's bound, not max_line_bytes: lowering the limit must not make written lines unreadable.
            AppendLog.scanLines(dir, tail, 0, MAX_FILE_BYTES, (end, line) -> lines.add(line));
            for (int i = 0; i < lines.size(); i++) {
                JournalLine l = Helpers.journalLineFromJson(text(lines.get(i)));
                Helpers.validateJournalLine(l);
                if (l.getEpoch() != baseline.getEpoch()) {
                    throw new IOException("tail line " + i + " is of reign " + l.getEpoch() + ", not "
                            + baseline.getEpoch());
                }
                if (i == 0) {
                    if (l.hasAppend()) {
                        throw new IOException("the tail has no header");
                    }
                    continue;
                }
                if (!l.hasAppend() || l.getAppend().getSeq() != last + 1) {
                    throw new IOException("tail line " + i + " does not follow seq " + last);
                }
                if (crc(l.getAppend()) != l.getCrc32C()) {
                    throw new IOException("tail line " + i + " (seq " + (last + 1) + ") fails its checksum");
                }
                last++;
                out.add(RedoReplayEntry.newBuilder().setSeq(last).addAllChanges(l.getAppend().getChangesList()).build());
            }
        }
        epoch = baseline.getEpoch();
        baseSeq = baseline.getSeq();
        lastSeq = last;
        promised = Math.max(promised, epoch);
        return out;
    }

    private void quarantine(Exception why) {
        String suffix = DAMAGED + System.currentTimeMillis();
        log.error("member journal {} fails verification and is moved aside ({}); this member starts"
                + " uninitialized and is re-based by the next reign", dir, why.getMessage());
        try {
            List<Path> moved = new ArrayList<>(tails());
            moved.add(dir.resolve(BASELINE));
            for (Path p : moved) {
                if (Files.exists(p, LinkOption.NOFOLLOW_LINKS)) {
                    Files.move(p, p.resolveSibling(p.getFileName() + suffix));
                }
            }
            FsUtil.syncDirStrict(dir);
        } catch (IOException | DiskStoreException e) {
            throw new UncheckedIOException(new IOException("cannot move the damaged journal aside: "
                    + e.getMessage(), e));
        }
        initialized = false;
        damaged = true;
        epoch = 0;
        baseSeq = 0;
        lastSeq = 0;
        readCache = List.of();
    }

    private boolean hasDamaged() throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            return files.anyMatch(p -> p.getFileName().toString().contains(DAMAGED));
        }
    }

    // -----------------------------------------------------------------------
    // The reign protocol (ReplicatedJournal)
    // -----------------------------------------------------------------------

    private void requireLock() throws IOException {
        if (!locked()) {
            throw new IOException("member journal " + dir + " is closed");
        }
    }

    /** This journal's place, without a promise. */
    public synchronized Status status() throws IOException {
        requireLock();
        if (uncertain) {
            onIo(() -> {
                reloadIfUncertain();
                return null;
            });
        }
        return new Status(false, promised, epoch, lastSeq, initialized, damaged);
    }

    /**
     * Promises reign {@code e}, durably, if it is above every reign promised so
     * far, and answers with this journal's place in the same step: no line lands
     * between the answer and the promise.
     */
    public synchronized Status promise(long e) throws IOException {
        return onIo(() -> {
            reloadIfUncertain();
            if (e <= promised) {
                return new Status(false, promised, epoch, lastSeq, initialized, damaged);
            }
            // A newer reign: this journal is out of the in-sync set until that reign re-bases it.
            completed = Reign.NONE;
            write(PROMISE, json(() -> Helpers.journalPromiseToJson(JournalPromise.newBuilder().setEpoch(e).build())));
            promised = e;
            return new Status(true, promised, epoch, lastSeq, initialized, damaged);
        });
    }

    /** Every entry this journal holds: its baseline's, then its tail's. */
    public synchronized List<RedoReplayEntry> entries() throws IOException {
        return onIo(() -> {
            reloadIfUncertain();
            if (readCache == null) {
                readCache = read();
            }
            return readCache;
        });
    }

    /**
     * Receives one chunk of a baseline; the last chunk installs it: the baseline
     * of reign {@code e} at {@code seq} replaces this journal's, and its new tail
     * starts. Refused below this journal's promise, checked again at the install.
     */
    public synchronized void installChunk(String id, long e, long seq, List<RedoChange> chunk, boolean last)
            throws IOException {
        requireLock();
        if (e < promised) {
            throw new IOException("baseline of reign " + e + " is below this journal's promise " + promised);
        }
        if (!id.equals(installId)) {
            installId = id;
            installing = new ArrayList<>();
        }
        installing.addAll(chunk);
        if (last) {
            List<RedoChange> all = installing;
            installId = null;
            installing = null;
            onIo(() -> {
                installHere(e, seq, all);
                return null;
            });
        }
    }

    /** Installs the baseline of reign {@code e} at {@code seq} (see {@link #installChunk}). */
    public synchronized void install(long e, long seq, List<RedoChange> changes) throws IOException {
        onIo(() -> {
            installHere(e, seq, changes);
            return null;
        });
    }

    private void installHere(long e, long seq, List<RedoChange> changes) throws IOException {
        // Another baseline: ready again only once the sequencer completes the reign it belongs to.
        completed = Reign.NONE;
        if (e < promised) {
            throw new IOException("baseline of reign " + e + " is below this journal's promise " + promised);
        }
        JournalBaseline baseline = JournalBaseline.newBuilder().setEpoch(e).setSeq(seq).addAllChanges(changes).build();
        String body = json(() -> Helpers.journalBaselineToJson(baseline));
        try {
            if (!Helpers.journalBaselineFromJson(body).equals(baseline)) {
                throw new IOException("the baseline does not survive its own JSON");
            }
        } catch (ProtoException x) {
            throw new IOException("the baseline does not survive its own JSON: " + x.getMessage(), x);
        }
        uncertain = true;
        readCache = null;
        if (e > promised) {
            write(PROMISE, json(() -> Helpers.journalPromiseToJson(JournalPromise.newBuilder().setEpoch(e).build())));
            promised = e;
        }
        write(BASELINE, body);
        String tail = tailName(e, seq);
        Files.deleteIfExists(dir.resolve(tail));
        appendRaw(tail, json(() -> Helpers.journalLineToJson(JournalLine.newBuilder().setEpoch(e).build())));
        // AppendLog's directory sync on create is best-effort: make the new tail's entry durable before any line
        // in it can be acked.
        FsUtil.syncDirStrict(dir);
        epoch = e;
        baseSeq = seq;
        lastSeq = seq;
        initialized = true;
        uncertain = false;
        removeOtherTails(tail);
    }

    /**
     * Appends {@code op}, of reign {@code e}, after this journal's last seq, and
     * returns once it is on disk.
     */
    public synchronized void append(long e, RedoAppend op) throws IOException {
        try {
            onIo(() -> {
                appendHere(e, op);
                return null;
            });
        } catch (IOException | RuntimeException x) {
            // A line this journal failed or refused: the sequencer counts it out of the in-sync set.
            completed = Reign.NONE;
            throw x;
        }
    }

    private void appendHere(long e, RedoAppend op) throws IOException {
        if (uncertain || !initialized || e != epoch || e < promised || op.getSeq() != lastSeq + 1) {
            throw new IOException("line seq " + op.getSeq() + " of reign " + e + " does not follow this journal"
                    + " (reign " + epoch + ", promised " + promised + ", last seq " + lastSeq
                    + (uncertain ? ", uncertain" : "") + (initialized ? "" : ", uninitialized") + ")");
        }
        String line = line(e, op);
        if (line.getBytes(StandardCharsets.UTF_8).length > maxLineBytes) {
            throw new IOException("line seq " + op.getSeq() + " exceeds max_line_bytes " + maxLineBytes);
        }
        uncertain = true;
        readCache = null;
        appendRaw(tailName(epoch, baseSeq), line);
        lastSeq++;
        uncertain = false;
    }

    /**
     * The sequencer completed reign {@code e}, whose cluster was {@code members}
     * (their UUIDs): W members hold its baseline and the store has it. This journal
     * is ready if the baseline it holds is that reign's and nothing has failed or
     * been promised since.
     */
    public synchronized void reigned(long e, Set<String> members) {
        if (locked() && initialized && !uncertain && epoch == e && promised == e) {
            completed = new Reign(e, Set.copyOf(members));
        }
    }

    /**
     * The reign {@link #ready} counts, with its members, or {@link Reign#NONE} while it counts none; read without
     * the lock, so a reader never waits for an append's force.
     */
    public Reign completed() {
        return completed;
    }

    /** Whether this journal holds the baseline of the reign the sequencer last completed, and every line since. */
    public synchronized boolean ready() {
        long current = completed.epoch();
        return current > 0 && current == epoch && current == promised && initialized && !uncertain;
    }

    /**
     * At least the bytes {@code op}'s line takes in reign {@code e}, for a bound
     * of it: its CRC may print with up to 10 more digits than {@code op}'s does.
     */
    int lineBytes(long e, RedoAppend op) throws IOException {
        return line(e, op).getBytes(StandardCharsets.UTF_8).length + 10;
    }

    int maxLineBytes() {
        return maxLineBytes;
    }

    private String line(long e, RedoAppend op) throws IOException {
        JournalLine l = JournalLine.newBuilder().setEpoch(e).setAppend(op).setCrc32C(crc(op)).build();
        String body = json(() -> Helpers.journalLineToJson(l));
        try {
            if (!Helpers.journalLineFromJson(body).equals(l)) {
                throw new IOException("line seq " + op.getSeq() + " does not survive its own JSON");
            }
        } catch (ProtoException x) {
            throw new IOException("line seq " + op.getSeq() + " does not survive its own JSON: " + x.getMessage(), x);
        }
        return body;
    }

    private void reloadIfUncertain() {
        if (uncertain) {
            log.warn("member journal {}: a write failed; reading it again", dir);
            load();
        }
    }

    // -----------------------------------------------------------------------
    // Files
    // -----------------------------------------------------------------------

    private void appendRaw(String tail, String line) throws IOException {
        try {
            appendLine.accept(dir, tail);
            AppendLog.append(dir, tail, line.getBytes(StandardCharsets.UTF_8), 0600);
        } catch (DiskStoreException | UncheckedIOException x) {
            throw new IOException("append to " + tail + " failed: " + x.getMessage(), x);
        }
    }

    private void write(String name, String body) throws IOException {
        try {
            Snapshot.writeSnapshot(dir.resolve(name), body.getBytes(StandardCharsets.UTF_8), Snapshot.Opts.strict());
        } catch (DiskStoreException x) {
            throw new IOException("write of " + name + " failed: " + x.getMessage(), x);
        }
    }

    private List<Path> tails() throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            return files.filter(p -> {
                String f = p.getFileName().toString();
                return f.startsWith(TAIL_PREFIX) && f.endsWith(TAIL_SUFFIX);
            }).sorted().toList();
        }
    }

    private void removeOtherTails(String keep) {
        try {
            for (Path p : tails()) {
                if (!p.getFileName().toString().equals(keep)) {
                    Files.deleteIfExists(p);
                }
            }
        } catch (IOException e) {
            log.warn("member journal {}: could not remove an old tail: {}", dir, e.getMessage());
        }
    }

    static String tailName(long epoch, long seq) {
        return TAIL_PREFIX + epoch + "." + seq + TAIL_SUFFIX;
    }

    private static String text(byte[] b) {
        return new String(b, StandardCharsets.UTF_8);
    }

    private interface IoCall<T> {
        T call() throws IOException;
    }

    /**
     * Runs {@code call} on {@link #io} and waits for it without being interruptible, so the journal's state
     * always matches what its files hold; the caller's interrupt is kept for it.
     */
    private <T> T onIo(IoCall<T> call) throws IOException {
        Future<T> f;
        try {
            f = io.submit(call::call);
        } catch (RejectedExecutionException closed) {
            throw new IOException("member journal " + dir + " is closed", closed);
        }
        boolean interrupted = false;
        try {
            while (true) {
                try {
                    return f.get();
                } catch (InterruptedException x) {
                    interrupted = true;
                } catch (ExecutionException x) {
                    Throwable c = x.getCause();
                    if (c instanceof IOException i) {
                        throw i;
                    }
                    if (c instanceof RuntimeException r) {
                        throw r;
                    }
                    if (c instanceof Error err) {
                        throw err;
                    }
                    throw new IOException(c);
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private interface Json {
        String get() throws ProtoException;
    }

    private static String json(Json j) throws IOException {
        try {
            return j.get();
        } catch (ProtoException e) {
            throw new IOException(e.getMessage(), e);
        }
    }

    static int crc(RedoAppend op) {
        CRC32C c = new CRC32C();
        c.update(op.toByteArray());
        return (int) c.getValue();
    }

    /**
     * The state {@code entries} leave: one PUT per live row, in first-write
     * order, and nothing for a deleted one. Floor entries are PUTs that are never
     * deleted, so they stay.
     */
    static List<RedoChange> fold(List<RedoReplayEntry> entries) {
        Map<String, RedoChange> live = new LinkedHashMap<>();
        for (RedoReplayEntry e : entries) {
            for (RedoChange c : e.getChangesList()) {
                String k = c.getRecordType() + '\u0000' + EntryId.mapKey(c.getKey());
                if (c.getOp() == RedoOp.REDO_OP_DELETE) {
                    live.remove(k);
                } else {
                    live.put(k, c);
                }
            }
        }
        return new ArrayList<>(live.values());
    }

    @Override
    public synchronized void close() {
        // Not shutdownNow: an interrupt would close a journal file mid-write. No call is running (each holds
        // this monitor until its file operation is done), so nothing is left on the thread.
        // Revoke lock-free reads before another journal can take the volume.
        completed = Reign.NONE;
        io.shutdown();
        if (lockChannel.isOpen()) {
            try {
                lockChannel.close();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            } finally {
                synchronized (OPEN) {
                    OPEN.remove(dir);
                }
            }
        }
    }

    Path dir() {
        return dir;
    }

    boolean locked() {
        return lock.isValid();
    }
}
