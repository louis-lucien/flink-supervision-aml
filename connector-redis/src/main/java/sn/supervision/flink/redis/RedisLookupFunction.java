package sn.supervision.flink.redis;

import org.apache.flink.metrics.Counter;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.LookupFunction;
import org.apache.flink.table.types.logical.LogicalType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.JedisPooled;

import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Pour chaque clé de jointure : lecture du hash Redis '<prefix><clé>'.
 * Une clé absente renvoie zéro ligne (la jointure LEFT donne alors des NULL).
 * Les erreurs réseau sont retentées ; au-delà, l'exception remonte et Flink relance la tâche
 * depuis le dernier checkpoint, sans perte.
 */
public class RedisLookupFunction extends LookupFunction {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(RedisLookupFunction.class);

    private final String host;
    private final int port;
    private final int database;
    private final String password;
    private final int timeoutMs;
    private final String keyPrefix;
    private final int maxRetries;
    private final RedisRowConverter converter;
    private final int[] keyFields;      // colonnes de la table, dans l'ordre des clés de jointure
    private final int pkPos;            // position de la clé primaire parmi les clés de jointure
    private final List<LogicalType> fieldTypes;

    private transient JedisPooled jedis;
    private transient RowData.FieldGetter[] rowGetters;   // valeur de la colonne dans la ligne lue
    private transient RowData.FieldGetter[] keyGetters;   // valeur attendue dans la clé de jointure
    private transient Counter lookups;
    private transient Counter misses;
    private transient Counter errors;

    public RedisLookupFunction(String host, int port, int database, String password, int timeoutMs,
                               String keyPrefix, int maxRetries, RedisRowConverter converter,
                               int[] keyFields, int keyIndex, List<LogicalType> fieldTypes) {
        this.host = host;
        this.port = port;
        this.database = database;
        this.password = password;
        this.timeoutMs = timeoutMs;
        this.keyPrefix = keyPrefix;
        this.maxRetries = maxRetries;
        this.converter = converter;
        this.keyFields = keyFields;
        this.fieldTypes = fieldTypes;
        int pos = -1;
        for (int i = 0; i < keyFields.length; i++) {
            if (keyFields[i] == keyIndex) {
                pos = i;
            }
        }
        this.pkPos = pos;
    }

    @Override
    public void open(FunctionContext context) throws Exception {
        DefaultJedisClientConfig.Builder cfg = DefaultJedisClientConfig.builder()
                .database(database)
                .connectionTimeoutMillis(timeoutMs)
                .socketTimeoutMillis(timeoutMs);
        if (password != null && !password.isEmpty()) {
            cfg.password(password);
        }
        jedis = new JedisPooled(new HostAndPort(host, port), cfg.build());
        rowGetters = new RowData.FieldGetter[keyFields.length];
        keyGetters = new RowData.FieldGetter[keyFields.length];
        for (int i = 0; i < keyFields.length; i++) {
            LogicalType t = fieldTypes.get(keyFields[i]);
            rowGetters[i] = RowData.createFieldGetter(t, keyFields[i]);
            keyGetters[i] = RowData.createFieldGetter(t, i);
        }
        lookups = context.getMetricGroup().counter("redisLookups");
        misses = context.getMetricGroup().counter("redisMisses");
        errors = context.getMetricGroup().counter("redisErrors");
        LOG.info("Lookup Redis ouvert sur {}:{} (préfixe '{}')", host, port, keyPrefix);
    }

    @Override
    public Collection<RowData> lookup(RowData keyRow) throws IOException {
        if (keyRow.isNullAt(pkPos)) {
            return Collections.emptyList();
        }
        String key = keyRow.getString(pkPos).toString();
        lookups.inc();
        for (int attempt = 0; ; attempt++) {
            try {
                Map<String, String> hash = jedis.hgetAll(keyPrefix + key);
                if (hash == null || hash.isEmpty()) {
                    misses.inc();
                    return Collections.emptyList();
                }
                RowData row = converter.toRow(key, hash);
                return matchesOtherKeys(row, keyRow) ? Collections.singletonList(row) : Collections.emptyList();
            } catch (RuntimeException e) {
                errors.inc();
                if (attempt >= maxRetries) {
                    throw new IOException("Lecture Redis impossible pour la clé '" + keyPrefix + key + "'", e);
                }
                LOG.warn("Lecture Redis en échec (essai {}/{}) : {}", attempt + 1, maxRetries, e.getMessage());
                try {
                    Thread.sleep(200L * (attempt + 1));
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new IOException(ie);
                }
            }
        }
    }

    /** Égalités supplémentaires poussées par le planificateur dans les clés de jointure. */
    private boolean matchesOtherKeys(RowData row, RowData keyRow) {
        for (int i = 0; i < keyFields.length; i++) {
            if (i != pkPos && !Objects.equals(rowGetters[i].getFieldOrNull(row), keyGetters[i].getFieldOrNull(keyRow))) {
                return false;
            }
        }
        return true;
    }

    @Override
    public void close() {
        if (jedis != null) {
            jedis.close();
        }
    }
}
