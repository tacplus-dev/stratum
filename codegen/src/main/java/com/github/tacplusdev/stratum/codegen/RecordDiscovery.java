// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.codegen;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Discovers the record types the store holds: every message, in every proto
 * of the generation, that declares {@code option (spec.record)}.
 *
 * <p>A record is a record by that annotation alone. It used to be found through
 * the event-bus topic that carried it, because the store ingested records from
 * the bus; records are now written through the store's generated write surface
 * and the store declares {@code no_bus_ingest} (stratum#2), so a record needs no
 * topic to be held here.
 *
 * <p>This discovery feeds every stratum generator, so stratum's hand-written
 * code never names a record type. It reads .proto TEXT, so it applies the same
 * defaults tacplus applies wherever a declaration leaves something out.
 */
public final class RecordDiscovery {

    /** A (spec.query_field) filter criterion on a record field. */
    public static final class QueryField {
        public final String name;      // proto field name, e.g. "spiffe_id"
        public final String protoType; // scalar proto type, e.g. "string", "int64"
        public final boolean range;    // true = RANGE (from/to), false = EQ

        public QueryField(String name, String protoType, boolean range) {
            this.name = name;
            this.protoType = protoType;
            this.range = range;
        }
    }

    /** A discovered record type. */
    public static final class RecordDecl {
        /** Proto package, e.g. "letsencrypt". */
        public final String protoPackage;
        /** Simple message name, e.g. "LetsEncryptCert". */
        public final String typeName;
        /** Relative proto path, e.g. "services/letsencrypt.proto". */
        public final String protoRelPath;
        /**
         * Record key field from {@code (spec.record).key}, defaulted to
         * {@value RecordDiscovery#DEFAULT_RECORD_KEY} when the record declares
         * none — the same default tacplus applies (model.DefaultRecordKeyField).
         */
        public final String recordKey;
        /**
         * The key field's proto type: "string", or an integer type ("int64",
         * "uint64", ...). The redo contract keys an entry by a string or an
         * integer (redolog.RedoKey), so this picks the case.
         */
        public final String keyProtoType;
        /** Queryable fields (spec.query_field) — empty if the record declares none. */
        public final List<QueryField> queryFields;
        /**
         * (spec.record).mutability — "MUTABILITY_APPEND_ONLY" when the record type
         * is written once, "" otherwise (i.e. CRUD).
         */
        public final String mutability;
        /**
         * The record field carrying (spec.store_namespace) — the row's owning
         * TENANT. tacplus makes it mandatory on every (spec.record), so "" means
         * the declaration did not reach this discovery, which the generators
         * refuse rather than emit an unscoped query for.
         */
        public final String storeNamespaceField;
        /**
         * The record field carrying (spec.deleted_flag) — the one bool that records
         * a row's soft-delete state. "" when the record declares no marker.
         *
         * The detection rule mirrors tacplus's own parser.DeletedFlagField: exactly
         * one non-repeated bool field carrying the marker, and "" for anything else.
         */
        public final String deletedFlagField;
        /**
         * (spec.record).private — tacplus emits NO S2S RecordMap RPCs for such a
         * type, so the generated s2s impl methods for it must not be declared as
         * overrides of an interface that does not carry them.
         */
        public final boolean isPrivate;
        /**
         * (spec.record).durability — the level a write of this type is acked at:
         * "DURABILITY_MEMORY", "DURABILITY_LOCAL" or "DURABILITY_REMOTE". Always a
         * value: {@value RecordDiscovery#DEFAULT_DURABILITY} when the record
         * declares none, tacplus's default.
         */
        public final String durability;
        /** Java package from option java_package, e.g. "...model.types.services.letsencrypt". */
        public final String javaPackage;
        /** Java outer class name from option java_outer_classname, e.g. "Letsencrypt". */
        public final String outerClassName;
        /**
         * True for the sys record configpush.TenantSliceRecord alone: tacplus
         * carries it on the plane's S2S half only, so no C2S query serves it,
         * and it has no (spec.store_namespace) field (see
         * {@link RecordDiscovery#tenantSliceRecord}).
         */
        public final boolean s2sOnly;
        /** The store declares a client writer for this record, retiring its peer mutations. */
        public final boolean clientWrites;
        /**
         * (spec.record).residency.deleted_max_age_seconds: how long a row flagged by
         * {@link #deletedFlagField} survives its soft deletion before it expires and is
         * purged. Always a value: {@value RecordDiscovery#DEFAULT_DELETED_MAX_AGE_SECONDS}
         * when the record declares none or 0, tacplus's default
         * (parser.DefaultResidencyDeletedMaxAgeSeconds). Inert for a record with no
         * marker, which has no soft deletion to measure.
         */
        public final long deletedMaxAgeSeconds;

        public RecordDecl(String protoPackage, String typeName, String protoRelPath,
                          String recordKey, String keyProtoType, List<QueryField> queryFields,
                          String mutability, String storeNamespaceField, String deletedFlagField,
                          boolean isPrivate, String durability,
                          String javaPackage, String outerClassName) {
            this(protoPackage, typeName, protoRelPath, recordKey, keyProtoType, queryFields, mutability,
                    storeNamespaceField, deletedFlagField, isPrivate, durability, javaPackage, outerClassName,
                    false, false, DEFAULT_DELETED_MAX_AGE_SECONDS);
        }

        RecordDecl(String protoPackage, String typeName, String protoRelPath,
                   String recordKey, String keyProtoType, List<QueryField> queryFields,
                   String mutability, String storeNamespaceField, String deletedFlagField,
                   boolean isPrivate, String durability,
                   String javaPackage, String outerClassName, boolean s2sOnly, boolean clientWrites,
                   long deletedMaxAgeSeconds) {
            this.protoPackage = protoPackage;
            this.typeName = typeName;
            this.protoRelPath = protoRelPath;
            this.recordKey = recordKey;
            this.keyProtoType = keyProtoType;
            this.queryFields = queryFields;
            this.mutability = mutability;
            this.storeNamespaceField = storeNamespaceField;
            this.deletedFlagField = deletedFlagField;
            this.isPrivate = isPrivate;
            this.durability = durability;
            this.javaPackage = javaPackage;
            this.outerClassName = outerClassName;
            this.s2sOnly = s2sOnly;
            this.clientWrites = clientWrites;
            this.deletedMaxAgeSeconds = deletedMaxAgeSeconds;
        }

        /** True when the record type is written once and never updated or deleted. */
        public boolean isAppendOnly() {
            return MUTABILITY_APPEND_ONLY.equals(mutability);
        }

        /** The record's full proto name, e.g. "letsencrypt.LetsEncryptCert". */
        public String fullName() {
            return protoPackage + "." + typeName;
        }

        /** True when the key is a string; false for an integer key. */
        public boolean stringKey() {
            return "string".equals(keyProtoType);
        }

        @Override
        public String toString() {
            return fullName() + " (" + protoRelPath + ") key=" + recordKey + " " + durability
                    + (queryFields.isEmpty() ? "" : " query=" + queryFields.size())
                    + (mutability.isEmpty() ? "" : " " + mutability)
                    + (s2sOnly ? " s2s-only" : "");
        }
    }

    /**
     * The record key tacplus assumes when a record declares no {@code key:}
     * (its model.DefaultRecordKeyField). Both sides must agree: tacplus emits
     * the RPC family with this as the Pull/Watch order_by, so stratum has to
     * implement it under the same name.
     */
    public static final String DEFAULT_RECORD_KEY = "event_id";

    /** The durability tacplus gives a record that declares none (spec.Durability). */
    public static final String DEFAULT_DURABILITY = "DURABILITY_LOCAL";

    /**
     * The deleted_max_age_seconds tacplus gives a record that declares none or 0
     * (parser.DefaultResidencyDeletedMaxAgeSeconds): thirty days.
     */
    public static final long DEFAULT_DELETED_MAX_AGE_SECONDS = 2592000;

    /** The mutability preset that makes a record type write-once. */
    public static final String MUTABILITY_APPEND_ONLY = "MUTABILITY_APPEND_ONLY";

    private static final Pattern PACKAGE_DECL = Pattern.compile("^package\\s+(\\S+);");
    private static final Pattern JAVA_PACKAGE = Pattern.compile(
            "option\\s+java_package\\s*=\\s*\"([^\"]+)\"");
    private static final Pattern JAVA_OUTER_CLASSNAME = Pattern.compile(
            "option\\s+java_outer_classname\\s*=\\s*\"([^\"]+)\"");
    private static final Pattern MESSAGE_START = Pattern.compile("^message\\s+(\\w+)\\s*\\{");
    // The record key inside the (spec.record) literal, e.g. { key: "event_id" ... }.
    // Matched only against optionBlock's brace-balanced text, and only on a
    // bare "key:" — a bare "key:" also matches the tail of sort_key:/partition_key:,
    // which the lookbehind excludes.
    private static final Pattern RECORD_KEY = Pattern.compile(
            "(?<!\\w)key:\\s*\"(\\w+)\"");
    // Start of the (spec.record) annotation literal. Every clause is read only from
    // INSIDE that literal's balanced braces (see optionBlock): a regex alone
    // would run past the literal's closing brace into a later message.
    private static final Pattern RECORD_OPTION_START = Pattern.compile(
            "\\(spec\\.record\\)\\s*=\\s*\\{");
    // The mutability clause, e.g.  mutability: MUTABILITY_APPEND_ONLY
    private static final Pattern MUTABILITY = Pattern.compile(
            "(?<!\\w)mutability:\\s*(MUTABILITY_\\w+)");
    // The durability clause, e.g.  durability: DURABILITY_REMOTE
    private static final Pattern DURABILITY = Pattern.compile(
            "(?<!\\w)durability:\\s*(DURABILITY_\\w+)");
    // The purge clock inside the residency clause, e.g.
    //   residency: {idle_seconds: 3600 deleted_max_age_seconds: 2592000}
    // Matched only against optionBlock's brace-balanced text, as one plain decimal
    // value (tacplus refuses a negative one, VAL-2; a leading 0 is octal in text
    // format, so it is no plain decimal either). The name alone is matched too,
    // so a spelling the value pattern misses is refused rather than defaulted: a
    // purge cannot be undone.
    private static final Pattern DELETED_MAX_AGE_SECONDS = Pattern.compile(
            "(?<!\\w)deleted_max_age_seconds\\s*:\\s*(0|[1-9]\\d*)(?![\\w.])");
    private static final Pattern DELETED_MAX_AGE_SECONDS_NAME = Pattern.compile(
            "(?<!\\w)deleted_max_age_seconds(?!\\w)");
    private static final Pattern BLOCK_COMMENT = Pattern.compile("/\\*.*?\\*/", Pattern.DOTALL);
    // Whether the record option declares an s2s_read grant at all. Presence, not
    // content, is what gates the key criterion below — this mirrors tacplus's own
    // gate (record_map.go's declaresRead).
    private static final Pattern S2S_READ = Pattern.compile(
            "(?<!\\w)s2s_read:\\s*\\{");
    // The field carrying (spec.store_namespace) — the row's owning tenant, e.g.
    //   string namespace = 26 [(spec.store_namespace) = true, (spec.assert_max_size) = 256];
    private static final Pattern STORE_NAMESPACE_FIELD = Pattern.compile(
            "\\w[\\w.]*\\s+(\\w+)\\s*=\\s*\\d+\\s*\\[[^\\]]*\\(spec\\.store_namespace\\)\\s*=\\s*true");
    // The field carrying (spec.deleted_flag), e.g.
    //   bool deleted = 7 [(spec.deleted_flag) = true];
    // "(repeated )?<type>" is captured so the malformed declarations tacplus
    // refuses (DF-2/DF-3) can be told apart from an absent marker below.
    private static final Pattern DELETED_FLAG_FIELD = Pattern.compile(
            "(?<!\\w)(repeated\\s+)?(\\w[\\w.]*)\\s+(\\w+)\\s*=\\s*\\d+\\s*\\[[^\\]]*\\(spec\\.deleted_flag\\)\\s*=\\s*true");
    // A field carrying (spec.query_field), e.g.
    //   string spiffe_id = 4 [(spec.query_field) = {op: QUERY_OP_EQ}];
    private static final Pattern QUERY_FIELD = Pattern.compile(
            "(\\w[\\w.]*)\\s+(\\w+)\\s*=\\s*\\d+\\s*\\[[^\\]]*\\(spec\\.query_field\\)\\s*=\\s*\\{([^}]*)\\}");
    // Matched only against optionBlock's brace-balanced text.
    private static final Pattern RECORD_PRIVATE = Pattern.compile("\\bprivate\\s*:\\s*true\\b");
    // The store's (spec.record_store) literal, e.g.
    //   option (spec.record_store) = {no_bus_ingest: true, config_push: true};
    private static final Pattern RECORD_STORE_OPTION = Pattern.compile(
            "option\\s+\\(spec\\.record_store\\)\\s*=\\s*\\{");
    private static final Pattern CONFIG_PUSH = Pattern.compile("(?<!\\w)config_push\\s*:\\s*true\\b");
    private static final Pattern CONFIG_PUSH_WRITERS = Pattern.compile("\\bconfig_push_writers\\s*:?\\s*[<{]");

    /**
     * The sys record a {@code (spec.record_store).config_push} store holds its
     * tenant's pushed config slices in (tacplus#927), as tacplus names it
     * (proto.TenantSliceRecordPackage, -Name, -Proto and -Key).
     */
    static final String TENANT_SLICE_RECORD_PACKAGE = "configpush";
    static final String TENANT_SLICE_RECORD_NAME = "TenantSliceRecord";
    static final String TENANT_SLICE_RECORD_PROTO = "sys/configpush.proto";
    static final String TENANT_SLICE_RECORD_KEY = "slice_field";

    private RecordDiscovery() {}

    /**
     * Scans all .proto files under baseDir for record types: every
     * (spec.record), then configpush.TenantSliceRecord when the store declares
     * (spec.record_store).config_push.
     */
    public static List<RecordDecl> discover(Path baseDir) throws IOException {
        List<RecordDecl> result = new ArrayList<>();
        if (!Files.isDirectory(baseDir)) {
            return result;
        }
        boolean configPush = false;
        boolean clientWrites = false;
        List<Path> protos;
        try (Stream<Path> files = Files.walk(baseDir)) {
            protos = files.filter(p -> p.toString().endsWith(".proto")).sorted().toList();
        }
        for (Path proto : protos) {
            List<String> lines = stripLineComments(Files.readAllLines(proto));
            scanProto(proto, baseDir, lines, result);
            String storeOption = optionBlock(String.join("\n", lines), RECORD_STORE_OPTION);
            if (CONFIG_PUSH.matcher(storeOption).find()) {
                configPush = true;
                clientWrites |= CONFIG_PUSH_WRITERS.matcher(storeOption).find();
            }
        }
        if (configPush) {
            result.add(tenantSliceRecord(baseDir, clientWrites));
        }
        return result;
    }

    /**
     * configpush.TenantSliceRecord as the store's record plane carries it
     * (tacplus#927): no (spec.record) of its own, since tacplus injects it into
     * a config_push store's plane alone, on its S2S half, so it is read here
     * from its sys proto with tacplus's fixed shape (proto.tenantSliceRecordType):
     * keyed by its int32 slice_field, acked at LOCAL, CRUD, nothing to query on.
     *
     * <p>It has no (spec.store_namespace) field. It needs none: a tenant-owned
     * store's instance is one tenant's, every call to the plane is routed to
     * it by target_tenant and held to it at the tenant door (tacplus#207), so
     * every entry is that tenant's. The generators hold it to no namespace.
     */
    static RecordDecl tenantSliceRecord(Path baseDir, boolean clientWrites) throws IOException {
        String fullName = TENANT_SLICE_RECORD_PACKAGE + "." + TENANT_SLICE_RECORD_NAME;
        Path proto = baseDir.resolve(TENANT_SLICE_RECORD_PROTO);
        String missing = "the store declares (spec.record_store).config_push, but " + fullName
                + " is not in " + proto + ": a tacplus that injects it is older than this build expects";
        if (!Files.isRegularFile(proto)) {
            throw new IOException(missing);
        }
        List<String> lines = stripLineComments(Files.readAllLines(proto));
        String protoPackage = "";
        String javaPackage = "";
        String outerClassName = "";
        boolean declared = false;
        for (String line : lines) {
            String trimmed = line.trim();
            Matcher m = PACKAGE_DECL.matcher(trimmed);
            if (m.matches()) {
                protoPackage = m.group(1);
            }
            Matcher jp = JAVA_PACKAGE.matcher(trimmed);
            if (jp.find()) {
                javaPackage = jp.group(1);
            }
            Matcher joc = JAVA_OUTER_CLASSNAME.matcher(trimmed);
            if (joc.find()) {
                outerClassName = joc.group(1);
            }
            Matcher msg = MESSAGE_START.matcher(trimmed);
            if (msg.find() && msg.group(1).equals(TENANT_SLICE_RECORD_NAME)) {
                declared = true;
            }
        }
        if (!declared || !protoPackage.equals(TENANT_SLICE_RECORD_PACKAGE)) {
            throw new IOException(missing);
        }
        if (outerClassName.isEmpty()) {
            outerClassName = defaultOuterClassName(proto);
        }
        String relPath = baseDir.relativize(proto).toString();
        return new RecordDecl(protoPackage, TENANT_SLICE_RECORD_NAME, relPath,
                TENANT_SLICE_RECORD_KEY, "int32", List.of(), "", "", "", false,
                DEFAULT_DURABILITY, javaPackage, outerClassName, true, clientWrites,
                DEFAULT_DELETED_MAX_AGE_SECONDS);
    }

    /**
     * protoc's outer class name for a file that declares no
     * java_outer_classname: the file's base name in camel case
     * (configpush.proto: Configpush).
     */
    private static String defaultOuterClassName(Path proto) {
        String base = proto.getFileName().toString().replaceFirst("\\.proto$", "");
        StringBuilder b = new StringBuilder();
        boolean up = true;
        for (char c : base.toCharArray()) {
            if (!Character.isLetterOrDigit(c)) {
                up = true;
                continue;
            }
            b.append(up ? Character.toUpperCase(c) : c);
            up = Character.isDigit(c);
        }
        return b.toString();
    }

    private static void scanProto(Path proto, Path baseDir, List<String> lines, List<RecordDecl> result)
            throws IOException {
        String relPath = baseDir.relativize(proto).toString();

        String protoPackage = "";
        String javaPackage = "";
        String outerClassName = "";
        for (String line : lines) {
            String trimmed = line.trim();
            Matcher m = PACKAGE_DECL.matcher(trimmed);
            if (m.matches()) {
                protoPackage = m.group(1);
            }
            Matcher jp = JAVA_PACKAGE.matcher(trimmed);
            if (jp.find()) {
                javaPackage = jp.group(1);
            }
            Matcher joc = JAVA_OUTER_CLASSNAME.matcher(trimmed);
            if (joc.find()) {
                outerClassName = joc.group(1);
            }
        }

        // Every top-level message's brace-balanced body, in file order.
        int i = 0;
        while (i < lines.size()) {
            Matcher msgStart = MESSAGE_START.matcher(lines.get(i).trim());
            if (!msgStart.find()) {
                i++;
                continue;
            }
            String name = msgStart.group(1);
            StringBuilder block = new StringBuilder();
            int depth = 0;
            int j = i;
            while (j < lines.size()) {
                String l = lines.get(j);
                block.append(l).append('\n');
                for (char c : l.toCharArray()) {
                    if (c == '{') depth++;
                    else if (c == '}') depth--;
                }
                j++;
                if (depth == 0 && j > i) break;
            }
            i = j;

            String body = block.toString();
            String recordOption = optionBlock(body, RECORD_OPTION_START);
            if (recordOption.isEmpty()) {
                continue;
            }
            String recordKey = parseRecordKey(recordOption);
            List<QueryField> queryFields = parseQueryFields(body);
            if (S2S_READ.matcher(recordOption).find()) {
                queryFields = withKeyCriterion(queryFields, recordKey, body);
            }
            result.add(new RecordDecl(protoPackage, name, relPath,
                    recordKey, keyType(recordKey, body), queryFields,
                    parseMutability(recordOption), parseStoreNamespaceField(body),
                    parseDeletedFlagField(body), parsePrivate(recordOption),
                    parseDurability(recordOption), javaPackage, outerClassName, false, false,
                    parseDeletedMaxAgeSeconds(protoPackage + "." + name, recordOption)));
        }
    }

    /**
     * The record's key field, read only from inside its own (spec.record)
     * literal and defaulted the way tacplus defaults it.
     */
    private static String parseRecordKey(String recordOption) {
        Matcher m = RECORD_KEY.matcher(recordOption);
        return m.find() ? m.group(1) : DEFAULT_RECORD_KEY;
    }

    /** The key field's declared proto type; "string" when it cannot be found. */
    private static String keyType(String key, String body) {
        Matcher m = fieldDeclPattern(key).matcher(body);
        return m.find() && m.group(1) == null ? m.group(2).trim() : "string";
    }

    /** The record's declared mutability, "" when it declares none (i.e. CRUD). */
    private static String parseMutability(String recordOption) {
        Matcher m = MUTABILITY.matcher(recordOption);
        return m.find() ? m.group(1) : "";
    }

    /**
     * The record's declared durability, {@link #DEFAULT_DURABILITY} when it
     * declares none or declares DURABILITY_UNSPECIFIED (which spec.proto defines
     * as LOCAL).
     */
    static String parseDurability(String recordOption) {
        Matcher m = DURABILITY.matcher(recordOption);
        if (!m.find() || "DURABILITY_UNSPECIFIED".equals(m.group(1))) {
            return DEFAULT_DURABILITY;
        }
        return m.group(1);
    }

    /**
     * The record's residency.deleted_max_age_seconds,
     * {@link #DEFAULT_DELETED_MAX_AGE_SECONDS} when it declares none or 0, which
     * spec.proto defines as the platform default, never "never". Refused when the
     * literal names it more than once or not as one plain decimal value, or when it
     * is too large to be milliseconds: defaulting a grace that was declared would
     * purge rows at the wrong time, for good.
     */
    static long parseDeletedMaxAgeSeconds(String fullName, String recordOption) throws IOException {
        // Line comments are gone already (stripLineComments); a block comment inside the literal declares
        // nothing either, so a commented-out grace is never read as the declared one. A comment fragment
        // left over means the two passes disagree (a "//" inside a block comment cut it short), so what the
        // literal declares cannot be told, and generation is refused.
        recordOption = BLOCK_COMMENT.matcher(recordOption).replaceAll(" ");
        if (recordOption.contains("/*") || recordOption.contains("*/")) {
            throw new IOException(fullName + ": (spec.record) has a block comment this build cannot read around,"
                    + " so it cannot tell which residency.deleted_max_age_seconds is declared");
        }
        Matcher name = DELETED_MAX_AGE_SECONDS_NAME.matcher(recordOption);
        int named = 0;
        while (name.find()) {
            named++;
        }
        if (named == 0) {
            return DEFAULT_DELETED_MAX_AGE_SECONDS;
        }
        Matcher m = DELETED_MAX_AGE_SECONDS.matcher(recordOption);
        if (named > 1 || !m.find()) {
            throw new IOException(fullName + ": (spec.record).residency.deleted_max_age_seconds is not one plain"
                    + " decimal value this build can read, and a grace that was declared is never defaulted");
        }
        long seconds;
        try {
            seconds = Long.parseLong(m.group(1));
        } catch (NumberFormatException tooLarge) {
            seconds = Long.MAX_VALUE;
        }
        if (seconds > Long.MAX_VALUE / 1000) {
            throw new IOException(fullName + ": (spec.record).residency.deleted_max_age_seconds " + m.group(1)
                    + " is too large to be measured in milliseconds");
        }
        return seconds == 0 ? DEFAULT_DELETED_MAX_AGE_SECONDS : seconds;
    }

    /**
     * The field carrying (spec.store_namespace) — the row's owning tenant. "" only
     * when the message declares none, which tacplus itself refuses for a record
     * (ValidateRecordNamespaceAnnotations).
     */
    private static String parseStoreNamespaceField(String body) {
        Matcher m = STORE_NAMESPACE_FIELD.matcher(body);
        return m.find() ? m.group(1) : "";
    }

    /**
     * The field carrying (spec.deleted_flag), or "" when the record declares none.
     * Mirrors tacplus's parser.DeletedFlagField exactly, including its answers to
     * the cases tacplus's own validator refuses first: a repeated or non-bool
     * marked field (DF-2) and a second marked field (DF-3) both yield "".
     */
    private static String parseDeletedFlagField(String body) {
        Matcher m = DELETED_FLAG_FIELD.matcher(body);
        String found = "";
        while (m.find()) {
            if (m.group(1) != null || !"bool".equals(m.group(2))) {
                return ""; // DF-2: not a non-repeated bool
            }
            if (!found.isEmpty()) {
                return ""; // DF-3: a row has one soft-delete state
            }
            found = m.group(3);
        }
        return found;
    }

    /** True when the (spec.record) literal declares {@code private: true}. */
    static boolean parsePrivate(String recordOption) {
        return RECORD_PRIVATE.matcher(recordOption).find();
    }

    /**
     * The brace-balanced option literal, or "" if the option is absent.
     */
    private static String optionBlock(String body, Pattern optionStart) {
        Matcher start = optionStart.matcher(body);
        if (!start.find()) {
            return "";
        }
        int open = start.end() - 1; // index of the literal's opening brace
        int depth = 0;
        for (int i = open; i < body.length(); i++) {
            char c = body.charAt(i);
            if (c == '{') {
                depth++;
            } else if (c == '}') {
                depth--;
                if (depth == 0) {
                    return body.substring(open, i + 1);
                }
            }
        }
        return ""; // unbalanced: protoc will complain about it first
    }

    /** Drops // line comments so commented-out proto cannot be parsed as declared. */
    static List<String> stripLineComments(List<String> lines) {
        List<String> out = new ArrayList<>(lines.size());
        for (String line : lines) {
            int idx = line.indexOf("//");
            out.add(idx >= 0 ? line.substring(0, idx) : line);
        }
        return out;
    }

    private static List<QueryField> parseQueryFields(String body) {
        List<QueryField> fields = new ArrayList<>();
        Matcher m = QUERY_FIELD.matcher(body);
        while (m.find()) {
            String protoType = m.group(1);
            String name = m.group(2);
            boolean range = m.group(3).contains("QUERY_OP_RANGE");
            fields.add(new QueryField(name, protoType, range));
        }
        return fields;
    }

    // A field declaration for a given name, e.g. "string spiffe_id = 4" or
    // "repeated string tags = 5" or "map<string, string> labels = 6".
    private static Pattern fieldDeclPattern(String name) {
        return Pattern.compile("(?<!\\w)(repeated\\s+)?([\\w.]+(?:\\s*<[^>]*>)?)\\s+"
                + Pattern.quote(name) + "\\s*=\\s*\\d+");
    }

    /**
     * Folds a record's key field into its query fields as an implicit EQ
     * criterion, when it is not already an explicit one.
     *
     * tacplus folds the key into the plane's {@code <T>Filter} whenever the record
     * declares (spec.record).s2s_read (record_map.go, appendKeyFilterCriterion,
     * gated on declaresRead), even when the key carries no (spec.query_field).
     * Stratum's match<T>() is generated from this class's OWN query field list,
     * so without this it never checked the key criterion a reader sent and a
     * point read for a wrong id matched every row. Skipped when the key's own
     * declaration is repeated or a map, as tacplus skips it.
     */
    private static List<QueryField> withKeyCriterion(List<QueryField> fields, String key, String body) {
        for (QueryField qf : fields) {
            if (qf.name.equals(key)) {
                return fields;
            }
        }
        Matcher m = fieldDeclPattern(key).matcher(body);
        if (!m.find() || m.group(1) != null) {
            return fields; // key field not found, or declared repeated
        }
        String type = m.group(2).trim();
        if (type.startsWith("map")) {
            return fields;
        }
        List<QueryField> withKey = new ArrayList<>(fields);
        withKey.add(new QueryField(key, type, false));
        return withKey;
    }
}
