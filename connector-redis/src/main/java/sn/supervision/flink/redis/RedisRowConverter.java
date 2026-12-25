package sn.supervision.flink.redis;

import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Convertit un hash Redis en ligne Flink.
 * La colonne clé reçoit la valeur de jointure ; les autres colonnes reçoivent le champ du hash de même nom
 * (NULL si le champ est absent ou illisible, pour qu'une donnée de référence mal saisie ne fasse pas tomber le job).
 */
public final class RedisRowConverter implements Serializable {

    private static final long serialVersionUID = 1L;

    static final Set<LogicalTypeRoot> SUPPORTED = EnumSet.of(
            LogicalTypeRoot.CHAR, LogicalTypeRoot.VARCHAR, LogicalTypeRoot.BOOLEAN,
            LogicalTypeRoot.INTEGER, LogicalTypeRoot.BIGINT, LogicalTypeRoot.DOUBLE, LogicalTypeRoot.DECIMAL);

    private final String[] fieldNames;
    private final LogicalType[] fieldTypes;
    private final int keyIndex;

    public RedisRowConverter(List<String> fieldNames, List<LogicalType> fieldTypes, int keyIndex) {
        if (fieldNames.size() != fieldTypes.size()) {
            throw new IllegalArgumentException("Noms et types de colonnes incohérents");
        }
        for (int i = 0; i < fieldTypes.size(); i++) {
            if (!SUPPORTED.contains(fieldTypes.get(i).getTypeRoot())) {
                throw new IllegalArgumentException("Type non pris en charge pour la colonne '" + fieldNames.get(i)
                        + "' : " + fieldTypes.get(i) + ". Types acceptés : " + SUPPORTED);
            }
        }
        LogicalTypeRoot keyRoot = fieldTypes.get(keyIndex).getTypeRoot();
        if (keyRoot != LogicalTypeRoot.VARCHAR && keyRoot != LogicalTypeRoot.CHAR) {
            throw new IllegalArgumentException("La clé primaire doit être de type STRING");
        }
        this.fieldNames = fieldNames.toArray(new String[0]);
        this.fieldTypes = fieldTypes.toArray(new LogicalType[0]);
        this.keyIndex = keyIndex;
    }

    public RowData toRow(String key, Map<String, String> hash) {
        GenericRowData row = new GenericRowData(fieldNames.length);
        for (int i = 0; i < fieldNames.length; i++) {
            String raw = i == keyIndex ? key : hash.get(fieldNames[i]);
            row.setField(i, parse(raw, fieldTypes[i]));
        }
        return row;
    }

    static Object parse(String raw, LogicalType type) {
        if (raw == null) {
            return null;
        }
        String v = raw.trim();
        try {
            switch (type.getTypeRoot()) {
                case CHAR:
                case VARCHAR:
                    return StringData.fromString(raw);
                case BOOLEAN:
                    if (v.equalsIgnoreCase("true") || v.equals("1")) return Boolean.TRUE;
                    if (v.equalsIgnoreCase("false") || v.equals("0")) return Boolean.FALSE;
                    return null;
                case INTEGER:
                    return Integer.parseInt(v);
                case BIGINT:
                    return Long.parseLong(v);
                case DOUBLE:
                    return Double.parseDouble(v);
                case DECIMAL:
                    DecimalType d = (DecimalType) type;
                    return DecimalData.fromBigDecimal(new BigDecimal(v), d.getPrecision(), d.getScale());
                default:
                    return null;
            }
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
