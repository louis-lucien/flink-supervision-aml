package sn.supervision.flink.redis;

import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.BooleanType;
import org.apache.flink.table.types.logical.DoubleType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarCharType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RedisRowConverterTest {

    private static final List<String> NAMES = List.of("code", "niveau", "score", "plafond", "actif", "taux");
    private static final List<LogicalType> TYPES = List.of(
            VarCharType.STRING_TYPE, VarCharType.STRING_TYPE, new IntType(), new BigIntType(),
            new BooleanType(), new DoubleType());

    @Test
    void remplitLaCleEtLesChampsDuHash() {
        RedisRowConverter c = new RedisRowConverter(NAMES, TYPES, 0);
        RowData row = c.toRow("KP", Map.of("niveau", "ELEVE", "score", "95", "plafond", "5000000",
                "actif", "true", "taux", "0.75"));
        assertEquals("KP", row.getString(0).toString());
        assertEquals("ELEVE", row.getString(1).toString());
        assertEquals(95, row.getInt(2));
        assertEquals(5_000_000L, row.getLong(3));
        assertTrue(row.getBoolean(4));
        assertEquals(0.75, row.getDouble(5), 1e-9);
    }

    @Test
    void champAbsentOuIllisibleDonneNull() {
        RedisRowConverter c = new RedisRowConverter(NAMES, TYPES, 0);
        RowData row = c.toRow("IR", Map.of("score", "pas-un-nombre", "actif", "peut-etre"));
        assertTrue(row.isNullAt(1));
        assertTrue(row.isNullAt(2));
        assertTrue(row.isNullAt(3));
        assertTrue(row.isNullAt(4));
    }

    @Test
    void booleensAcceptesSousFormeNumerique() {
        assertEquals(Boolean.TRUE, RedisRowConverter.parse("1", new BooleanType()));
        assertEquals(Boolean.FALSE, RedisRowConverter.parse("0", new BooleanType()));
        assertNull(RedisRowConverter.parse(null, new BooleanType()));
    }

    @Test
    void typeNonPrisEnChargeRefuseDesLaCreation() {
        assertThrows(IllegalArgumentException.class, () -> new RedisRowConverter(
                List.of("code", "maj"), List.of(VarCharType.STRING_TYPE, new TimestampType(3)), 0));
    }

    @Test
    void cleNonTexteRefusee() {
        assertThrows(IllegalArgumentException.class, () -> new RedisRowConverter(
                List.of("id", "niveau"), List.of(new IntType(), VarCharType.STRING_TYPE), 0));
    }
}
