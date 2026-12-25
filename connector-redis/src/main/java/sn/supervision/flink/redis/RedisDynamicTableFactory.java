package sn.supervision.flink.redis;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.lookup.LookupOptions;
import org.apache.flink.table.connector.source.lookup.cache.DefaultLookupCache;
import org.apache.flink.table.connector.source.lookup.cache.LookupCache;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Fabrique du connecteur, découverte par Flink via META-INF/services.
 *
 * <pre>
 * CREATE TABLE pays_risque (
 *   code STRING, niveau STRING, libelle STRING,
 *   PRIMARY KEY (code) NOT ENFORCED
 * ) WITH (
 *   'connector' = 'redis-lookup', 'host' = 'redis', 'key-prefix' = 'pays:',
 *   'lookup.cache' = 'PARTIAL', 'lookup.partial-cache.expire-after-write' = '30 s'
 * );
 * </pre>
 */
public class RedisDynamicTableFactory implements DynamicTableSourceFactory {

    public static final String IDENTIFIER = "redis-lookup";

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        Set<ConfigOption<?>> s = new HashSet<>();
        s.add(RedisOptions.HOST);
        return s;
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        Set<ConfigOption<?>> s = new HashSet<>();
        s.add(RedisOptions.PORT);
        s.add(RedisOptions.DATABASE);
        s.add(RedisOptions.PASSWORD);
        s.add(RedisOptions.KEY_PREFIX);
        s.add(RedisOptions.TIMEOUT);
        s.add(LookupOptions.CACHE_TYPE);
        s.add(LookupOptions.PARTIAL_CACHE_EXPIRE_AFTER_ACCESS);
        s.add(LookupOptions.PARTIAL_CACHE_EXPIRE_AFTER_WRITE);
        s.add(LookupOptions.PARTIAL_CACHE_CACHE_MISSING_KEY);
        s.add(LookupOptions.PARTIAL_CACHE_MAX_ROWS);
        s.add(LookupOptions.MAX_RETRIES);
        return s;
    }

    @Override
    public DynamicTableSource createDynamicTableSource(Context context) {
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        helper.validate();
        ReadableConfig options = helper.getOptions();

        ResolvedSchema schema = context.getCatalogTable().getResolvedSchema();
        UniqueConstraint pk = schema.getPrimaryKey().orElseThrow(() -> new IllegalArgumentException(
                "Une table 'redis-lookup' doit déclarer une clé primaire (la clé Redis)"));
        if (pk.getColumns().size() != 1) {
            throw new IllegalArgumentException("La clé primaire d'une table 'redis-lookup' doit tenir sur une colonne");
        }
        RowType rowType = (RowType) context.getPhysicalRowDataType().getLogicalType();
        List<String> names = rowType.getFieldNames();
        List<LogicalType> types = rowType.getChildren();
        int keyIndex = names.indexOf(pk.getColumns().get(0));

        // Valide les types dès la création de la table (erreur lisible dans le client SQL).
        new RedisRowConverter(names, types, keyIndex);

        LookupCache cache = null;
        if (options.get(LookupOptions.CACHE_TYPE) == LookupOptions.LookupCacheType.PARTIAL) {
            cache = DefaultLookupCache.fromConfig(options);
        } else if (options.get(LookupOptions.CACHE_TYPE) == LookupOptions.LookupCacheType.FULL) {
            throw new IllegalArgumentException("'lookup.cache' = 'FULL' n'est pas pris en charge : utiliser 'PARTIAL' ou 'NONE'");
        }

        return new RedisDynamicTableSource(
                options.get(RedisOptions.HOST),
                options.get(RedisOptions.PORT),
                options.get(RedisOptions.DATABASE),
                options.getOptional(RedisOptions.PASSWORD).orElse(null),
                (int) options.get(RedisOptions.TIMEOUT).toMillis(),
                options.get(RedisOptions.KEY_PREFIX),
                options.get(LookupOptions.MAX_RETRIES),
                names, types, keyIndex, cache);
    }
}
