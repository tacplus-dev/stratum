// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.codegen;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * configpush.TenantSliceRecord, the sys record a store declaring
 * {@code (spec.record_store).config_push} holds its tenant's pushed config
 * slices in (tacplus#927, stratum#62).
 *
 * <p>It is no {@code (spec.record)}: tacplus injects it into the store's record
 * plane alone, on its S2S half, keyed by its int32 {@code slice_field}, acked at
 * LOCAL, with no {@code (spec.store_namespace)} field, since the instance is one
 * tenant's and the plane's tenant door already holds every call to it. So
 * discovery finds it by the store's declaration, not by an annotation of its
 * own, and the generators serve it with no namespace and no C2S half.
 */
class TenantSliceRecordTest {

    private static final String HOST_PKG = "com/github/tacplusdev/stratum";

    @Test
    void aConfigPushStoreHoldsTheSysRecord(@TempDir Path dir) throws IOException {
        tree(dir, true, true);

        List<RecordDiscovery.RecordDecl> records = RecordDiscovery.discover(dir);

        RecordDiscovery.RecordDecl slice = find(records, "configpush.TenantSliceRecord");
        assertEquals("slice_field", slice.recordKey);
        assertEquals("int32", slice.keyProtoType);
        assertEquals("", slice.storeNamespaceField, "the record carries no tenant: the instance is one tenant's");
        assertEquals("DURABILITY_LOCAL", slice.durability);
        assertTrue(slice.s2sOnly);
        assertFalse(slice.isPrivate);
        assertFalse(slice.isAppendOnly());
        assertTrue(slice.queryFields.isEmpty());
        assertEquals("com.example.model.types.sys.configpush", slice.javaPackage);
        // No java_outer_classname: protoc's default, the file's name.
        assertEquals("Configpush", slice.outerClassName);

        RecordDiscovery.RecordDecl demo = find(records, "demo.DemoEvent");
        assertFalse(demo.s2sOnly);
    }

    @Test
    void aStoreWithoutConfigPushHoldsNoSliceRecord(@TempDir Path dir) throws IOException {
        tree(dir, false, true);

        for (RecordDiscovery.RecordDecl r : RecordDiscovery.discover(dir)) {
            assertFalse(r.fullName().equals("configpush.TenantSliceRecord"), r.toString());
        }
    }

    @Test
    void configPushWithoutTheSysRecordFailsTheBuild(@TempDir Path dir) throws IOException {
        tree(dir, true, false);

        IOException e = assertThrows(IOException.class, () -> RecordDiscovery.discover(dir));
        assertTrue(e.getMessage().contains("configpush.TenantSliceRecord"), e.getMessage());
    }

    @Test
    void aCommentedOutConfigPushIsNotDeclared(@TempDir Path dir) throws IOException {
        tree(dir, false, true);
        Files.writeString(dir.resolve("services/store.proto"), """
                syntax = "proto3";
                package store;
                // option (spec.record_store) = {no_bus_ingest: true, config_push: true};
                option (spec.record_store) = {no_bus_ingest: true};
                """);

        for (RecordDiscovery.RecordDecl r : RecordDiscovery.discover(dir)) {
            assertFalse(r.s2sOnly, r.toString());
        }
    }

    @Test
    void theS2SHalfServesItWithNoNamespace(@TempDir Path dir, @TempDir Path out) throws IOException {
        tree(dir, true, true);
        List<RecordDiscovery.RecordDecl> records = RecordDiscovery.discover(dir);
        VServiceDiscovery.RecordPlane plane = VServiceDiscovery.discoverRecordPlane(dir, "stratum");

        RecordMapImplGenerator.generate(out, plane.s2s, records);
        String src = Files.readString(out.resolve(HOST_PKG).resolve("StratumRecordMaps.java"));

        // Get: by key alone, held to no namespace.
        assertTrue(src.contains("store().get(\"configpush.TenantSliceRecord\", "
                + "StratumRecordTypes.tenantSliceRecordKey(req.getSliceField()), \"\", req.getTraceId());"), src);
        // The writes.
        for (String verb : new String[] {"Put", "InsertIfAbsent", "ReplaceIfUnchanged", "Delete"}) {
            assertTrue(src.contains("public Demoquery.RecordWriteResult " + lower(verb) + "TenantSliceRecord("), verb);
        }
        // Watch<T>Changes: every entry, the store's own feed; no namespace to filter on.
        assertTrue(src.contains("watchTenantSliceRecordChanges(Caller caller, "
                + "Demoquery.WatchTenantSliceRecordChangesRequest req)"), src);
        // Subscribed in the feed generation its snapshot was read in, and shared only within it.
        assertTrue(src.contains("long generation = store.feed().generation();"), src);
        assertTrue(src.contains("\"recordchanges.configpush.TenantSliceRecord@\" + generation, snapshot.iterator(), revision,"), src);
        assertTrue(src.contains("store.feed().watch(\"configpush.TenantSliceRecord\", null, generation, req.getFromRevision())"), src);
        // Its snapshot is at no revision below an entry's own, replayed or not.
        assertTrue(src.contains("long revision = store.watchRevision(\"configpush.TenantSliceRecord\", "
                + "req.getFromRevision(),"), src);
        assertTrue(src.contains("() -> store.scanSnapshot(\"configpush.TenantSliceRecord\", "
                + "com.example.model.types.sys.configpush.Configpush.TenantSliceRecord.class, snapshot));"), src);
        assertFalse(src.contains("store.revision("), src);
        // The query family scans every entry: there is no row namespace to pin to.
        assertTrue(src.contains("store().scan(\"configpush.TenantSliceRecord\", "
                + "com.example.model.types.sys.configpush.Configpush.TenantSliceRecord.class, ev -> true, ignored -> {});"), src);
        // Pages by the integer key in numeric order.
        assertTrue(src.contains("StratumHandler.pageSorted(matches, page, "
                + "ev -> java.util.List.of(StratumHandler.i64Key(ev.getSliceField())));"), src);
        // The demo record keeps its namespace.
        assertTrue(src.contains("req.getNamespace(), req.getTraceId());"), src);
    }

    @Test
    void clientWriterRetiresOnlyThePeerSliceMutations(@TempDir Path dir, @TempDir Path out) throws IOException {
        tree(dir, true, true);
        Files.writeString(dir.resolve("services/store.proto"), """
                syntax = "proto3";
                package store;
                option (spec.record_store) = {
                  config_push_writers: {c2s_service: "store.SliceWriter"},
                  config_push: true
                };
                """);
        List<RecordDiscovery.RecordDecl> records = RecordDiscovery.discover(dir);
        VServiceDiscovery.RecordPlane plane = VServiceDiscovery.discoverRecordPlane(dir, "stratum");
        RecordMapImplGenerator.generate(out, plane.s2s, records);
        RecordStoreGenerator.generate(out, records);
        Path pkg = out.resolve(HOST_PKG);
        String maps = Files.readString(pkg.resolve("StratumRecordMaps.java"));
        String types = Files.readString(pkg.resolve("StratumRecordTypes.java"));

        for (String verb : List.of("Put", "InsertIfAbsent", "ReplaceIfUnchanged", "Delete")) {
            assertFalse(maps.contains(lower(verb) + "TenantSliceRecord("), verb);
            assertFalse(types.contains(verb + "TenantSliceRecordRequest"), verb);
            assertTrue(maps.contains(lower(verb) + "DemoEvent("), verb);
            assertTrue(types.contains(verb + "DemoEventRequest"), verb);
        }
        assertTrue(maps.contains("getTenantSliceRecord("));
        assertTrue(maps.contains("watchTenantSliceRecordChanges("));
        assertTrue(types.contains("CONFIGPUSH_TENANT_SLICE_RECORD = new RecordType("));
    }

    @Test
    void theC2SHalfDoesNotCarryIt(@TempDir Path dir, @TempDir Path out) throws IOException {
        tree(dir, true, true);
        List<RecordDiscovery.RecordDecl> records = RecordDiscovery.discover(dir);
        VServiceDiscovery.RecordPlane plane = VServiceDiscovery.discoverRecordPlane(dir, "stratum");

        RecordQueryImplGenerator.generate(out, plane.c2s, records);
        String src = Files.readString(out.resolve(HOST_PKG).resolve("StratumRecordQueries.java"));

        assertFalse(src.contains("TenantSliceRecord"), src);
        assertTrue(src.contains("createDemoEventQuery"), src);
    }

    @Test
    void theStoreHoldsItToNoNamespace(@TempDir Path dir, @TempDir Path out) throws IOException {
        tree(dir, true, true);

        RecordStoreGenerator.generate(out, RecordDiscovery.discover(dir));
        String src = Files.readString(out.resolve(HOST_PKG).resolve("StratumRecordTypes.java"));

        assertTrue(src.contains("public static final RecordType CONFIGPUSH_TENANT_SLICE_RECORD = new RecordType("), src);
        assertTrue(src.contains("\"configpush.TenantSliceRecord\", Durability.DURABILITY_LOCAL,"), src);
        assertTrue(src.contains("m -> RedoKey.newBuilder().setIntKey(((com.example.model.types.sys.configpush"
                + ".Configpush.TenantSliceRecord) m).getSliceField()).build(),\n            m -> \"\");"), src);
        assertTrue(src.contains("return WriteOp.delete(CONFIGPUSH_TENANT_SLICE_RECORD, "
                + "RedoKey.newBuilder().setIntKey(r.getSliceField()).build(),\n                        \"\", "), src);
        assertTrue(src.contains("public static RedoKey tenantSliceRecordKey(int key)"), src);
    }

    // ----- fixture -----

    private static RecordDiscovery.RecordDecl find(List<RecordDiscovery.RecordDecl> records, String fullName) {
        for (RecordDiscovery.RecordDecl r : records) {
            if (r.fullName().equals(fullName)) {
                return r;
            }
        }
        throw new AssertionError(fullName + " not discovered in " + records);
    }

    /** The plane, a store (declaring config_push or not), a demo record and, optionally, the sys record. */
    private static void tree(Path dir, boolean configPush, boolean sysRecord) throws IOException {
        Files.createDirectories(dir.resolve("vservices"));
        Files.createDirectories(dir.resolve("services"));
        Files.createDirectories(dir.resolve("sys"));
        Files.writeString(dir.resolve("vservices/query.proto"), """
                syntax = "proto3";
                package demoquery;
                option java_package = "com.example.model.types.vservices.demoquery";
                option java_outer_classname = "Demoquery";

                option (spec.trait) = {
                  name: "query"
                  host: "stratum"
                  s2s_service: "DemoRecordMap"
                  c2s_service: "DemoRecordQuery"
                };

                // tacplus:generated-service recordmap
                service DemoRecordMap {
                  option (spec.service_s2s) = {label: "stratum"};
                  rpc CreateDemoEventQuery(OpenDemoEventQueryRequest) returns (QueryHandle);
                }

                // tacplus:generated-service recordmap
                service DemoRecordQuery {
                  option (spec.service_c2s) = {auth_entitled_users: true, label: "stratum"};
                  rpc CreateDemoEventQuery(OpenDemoEventQueryRequest) returns (QueryHandle);
                }
                """);
        Files.writeString(dir.resolve("services/store.proto"), """
                syntax = "proto3";
                package store;
                option (spec.service) = {tenant_owned: true};
                option (spec.record_store) = {no_bus_ingest: true%s};
                """.formatted(configPush ? ", config_push: true" : ""));
        Files.writeString(dir.resolve("vservices/demo.proto"), """
                syntax = "proto3";
                package demo;
                option java_package = "com.example.model.types.vservices.demo";
                option java_outer_classname = "Demo";

                message DemoEvent {
                  option (spec.record) = {key: "event_id"};
                  string event_id = 1;
                  string namespace = 2 [(spec.store_namespace) = true];
                }
                """);
        if (sysRecord) {
            Files.writeString(dir.resolve("sys/configpush.proto"), """
                    syntax = "proto3";
                    package configpush;
                    option java_package = "com.example.model.types.sys.configpush";

                    message ConfigPushSlice {
                      int32 slice_field = 1 [(spec.assert_gt) = 0];
                      int64 version = 2 [(spec.assert_gt) = 0];
                      bytes value = 3 [(spec.assert_max_size) = 4000000];
                      bool absent = 4;
                    }

                    // TenantSliceRecord is one pushed slice as a tenant's record store holds it.
                    message TenantSliceRecord {
                      // slice_field is the slice's registered tenant_slice_field: the entry's key.
                      int32 slice_field = 1 [(spec.assert_gt) = 0];
                      bytes value = 2 [(spec.assert_max_size) = 4000000];
                      string trace_id = 200;
                      bool noop = 201;
                    }
                    """);
        }
    }

    private static String lower(String s) {
        return Character.toLowerCase(s.charAt(0)) + s.substring(1);
    }
}
