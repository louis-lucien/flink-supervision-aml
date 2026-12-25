package sn.supervision.flink.redis;

import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.LookupTableSource;
import org.apache.flink.table.connector.source.lookup.LookupFunctionProvider;
import org.apache.flink.table.connector.source.lookup.PartialCachingLookupProvider;
import org.apache.flink.table.connector.source.lookup.cache.LookupCache;
import org.apache.flink.table.types.logical.LogicalType;

import java.util.List;

/** Table de référence Redis, utilisable uniquement en jointure temporelle (FOR SYSTEM_TIME AS OF). */
public class RedisDynamicTableSource implements LookupTableSource {

    private final String host;
    private final int port;
    private final int database;
    private final String password;
    private final int timeoutMs;
    private final String keyPrefix;
    private final int maxRetries;
    private final List<String> fieldNames;
    private final List<LogicalType> fieldTypes;
    private final int keyIndex;
    private final LookupCache cache;

    public RedisDynamicTableSource(String host, int port, int database, String password, int timeoutMs,
                                   String keyPrefix, int maxRetries, List<String> fieldNames,
                                   List<LogicalType> fieldTypes, int keyIndex, LookupCache cache) {
        this.host = host;
        this.port = port;
        this.database = database;
        this.password = password;
        this.timeoutMs = timeoutMs;
        this.keyPrefix = keyPrefix;
        this.maxRetries = maxRetries;
        this.fieldNames = fieldNames;
        this.fieldTypes = fieldTypes;
        this.keyIndex = keyIndex;
        this.cache = cache;
    }

    @Override
    public LookupRuntimeProvider getLookupRuntimeProvider(LookupContext context) {
        // Le planificateur peut ajouter aux clés de jointure des égalités sur d'autres colonnes
        // (ex. WHERE p.niveau = 'ELEVE') : la clé primaire est obligatoire, les autres servent de filtre.
        int[][] keys = context.getKeys();
        int[] keyFields = new int[keys.length];
        boolean hasPk = false;
        for (int i = 0; i < keys.length; i++) {
            if (keys[i].length != 1) {
                throw new IllegalArgumentException("Les champs imbriqués ne sont pas pris en charge comme clé de jointure");
            }
            keyFields[i] = keys[i][0];
            hasPk |= keyFields[i] == keyIndex;
        }
        if (!hasPk) {
            throw new IllegalArgumentException("La jointure sur une table 'redis-lookup' doit porter sur sa clé primaire '"
                    + fieldNames.get(keyIndex) + "'");
        }
        RedisLookupFunction fn = new RedisLookupFunction(host, port, database, password, timeoutMs, keyPrefix,
                maxRetries, new RedisRowConverter(fieldNames, fieldTypes, keyIndex), keyFields, keyIndex,
                fieldTypes);
        return cache == null ? LookupFunctionProvider.of(fn) : PartialCachingLookupProvider.of(fn, cache);
    }

    @Override
    public DynamicTableSource copy() {
        return new RedisDynamicTableSource(host, port, database, password, timeoutMs, keyPrefix, maxRetries,
                fieldNames, fieldTypes, keyIndex, cache);
    }

    @Override
    public String asSummaryString() {
        return "Redis(" + host + ":" + port + ", préfixe='" + keyPrefix + "')";
    }
}
