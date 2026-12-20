// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import java.util.function.Supplier;

import com.github.tacplusdev.stratum.StratumRecordTypes;
import com.github.tacplusdev.stratum.model.chassis.servicemanager.Caller;
import com.github.tacplusdev.stratum.model.s2sm.internal.grpc.servers.services.stratum.SliceWriter.SliceWriterHandler;
import com.github.tacplusdev.stratum.model.types.sys.configpush.Configpush;
import com.github.tacplusdev.stratum.model.types.sys.errors.ProtoException;
import com.github.tacplusdev.stratum.model.types.vservices.query.Query;

/**
 * The tenant's client writer for the row the config push feed watches. Update and Delete
 * name the revision they replace (the wrapper requires one above 0); any other stored
 * revision is ABORTED and nothing is written (tacplus#1275).
 */
public final class TenantSliceWriter implements SliceWriterHandler {
    private static final RecordType SLICE = StratumRecordTypes.CONFIGPUSH_TENANT_SLICE_RECORD;
    private final Supplier<RecordStore> store;

    public TenantSliceWriter(Supplier<RecordStore> store) {
        this.store = store;
    }

    @Override
    public Configpush.CreateTenantSliceRecordResponse createTenantSliceRecord(
            Caller caller, Configpush.CreateTenantSliceRecordRequest request) throws ProtoException {
        WriteOp op = WriteOp.insertIfAbsent(SLICE, request.getItem(), request.getDurability());
        Query.RecordWriteResult ack = store.get().write(op, request.getTraceId());
        return Configpush.CreateTenantSliceRecordResponse.newBuilder()
                .setRevision(ack.getRevision()).setDurabilityValue(ack.getDurabilityValue()).build();
    }

    @Override
    public Configpush.UpdateTenantSliceRecordResponse updateTenantSliceRecord(
            Caller caller, Configpush.UpdateTenantSliceRecordRequest request) throws ProtoException {
        WriteOp op = WriteOp.replaceIfRevision(SLICE, request.getItem(), request.getExpectedRevision(),
                request.getDurability());
        Query.RecordWriteResult ack = store.get().write(op, request.getTraceId());
        return Configpush.UpdateTenantSliceRecordResponse.newBuilder()
                .setRevision(ack.getRevision()).setDurabilityValue(ack.getDurabilityValue()).build();
    }

    @Override
    public Configpush.DeleteTenantSliceRecordResponse deleteTenantSliceRecord(
            Caller caller, Configpush.DeleteTenantSliceRecordRequest request) throws ProtoException {
        WriteOp op = WriteOp.deleteIfRevision(SLICE,
                StratumRecordTypes.tenantSliceRecordKey(request.getSliceField()), "", request.getExpectedRevision(),
                request.getDurability());
        Query.RecordWriteResult ack = store.get().write(op, request.getTraceId());
        return Configpush.DeleteTenantSliceRecordResponse.newBuilder()
                .setRevision(ack.getRevision()).setDurabilityValue(ack.getDurabilityValue()).build();
    }

    /** The stored slice and the revision an Update or Delete must name. */
    @Override
    public Configpush.GetTenantSliceRecordResponse getTenantSliceRecord(
            Caller caller, Configpush.GetTenantSliceRecordRequest request) throws ProtoException {
        RecordStore.Stored s = store.get().get(SLICE.fullName(),
                StratumRecordTypes.tenantSliceRecordKey(request.getSliceField()), "", request.getTraceId());
        return Configpush.GetTenantSliceRecordResponse.newBuilder()
                .setItem((Configpush.TenantSliceRecord) s.row).setRevision(s.revision).build();
    }
}
