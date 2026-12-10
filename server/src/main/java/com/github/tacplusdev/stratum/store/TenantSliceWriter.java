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

/** The tenant's client writer for the row the config push feed watches. */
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
        WriteOp op = WriteOp.replaceIfPresent(SLICE, request.getItem(), request.getDurability());
        Query.RecordWriteResult ack = store.get().write(op, request.getTraceId());
        return Configpush.UpdateTenantSliceRecordResponse.newBuilder()
                .setRevision(ack.getRevision()).setDurabilityValue(ack.getDurabilityValue()).build();
    }

    @Override
    public Configpush.DeleteTenantSliceRecordResponse deleteTenantSliceRecord(
            Caller caller, Configpush.DeleteTenantSliceRecordRequest request) throws ProtoException {
        WriteOp op = WriteOp.delete(SLICE, StratumRecordTypes.tenantSliceRecordKey(request.getSliceField()),
                "", request.getDurability());
        Query.RecordWriteResult ack = store.get().write(op, request.getTraceId());
        return Configpush.DeleteTenantSliceRecordResponse.newBuilder()
                .setRevision(ack.getRevision()).setDurabilityValue(ack.getDurabilityValue()).build();
    }
}
