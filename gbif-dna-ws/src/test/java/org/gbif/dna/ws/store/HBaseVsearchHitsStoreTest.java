package org.gbif.dna.ws.store;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.gbif.dna.core.hbase.ModulusSalt;
import org.gbif.dna.core.hbase.VsearchHitsTable;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.fasterxml.jackson.databind.ObjectMapper;

class HBaseVsearchHitsStoreTest {

  private static final String ID = "0cc175b9c0f1b6a831c399e269772661";
  private static final String HITS_JSON =
      "[{\"hitRank\":1,\"target\":\"t1\",\"identity\":99.5,\"class\":\"Insecta\"}]";

  private Table table;
  private HBaseVsearchHitsStore store;
  private final ModulusSalt salt = new ModulusSalt(100);

  @BeforeEach
  void setUp() throws Exception {
    Connection connection = mock(Connection.class);
    table = mock(Table.class);
    when(connection.getTable(any(TableName.class))).thenReturn(table);
    store = new HBaseVsearchHitsStore(connection, TableName.valueOf("t"), salt, new ObjectMapper());
  }

  private Result row(String id, String hitCount, String hits) {
    byte[] key = salt.salt(id);
    byte[] cf = Bytes.toBytes(VsearchHitsTable.COLUMN_FAMILY);
    List<Cell> cells =
        List.of(
            new KeyValue(key, cf, Bytes.toBytes(VsearchHitsTable.HIT_COUNT), Bytes.toBytes(hitCount)),
            new KeyValue(key, cf, Bytes.toBytes(VsearchHitsTable.HITS), Bytes.toBytes(hits)),
            new KeyValue(key, cf, Bytes.toBytes(VsearchHitsTable.RUN_TS), Bytes.toBytes("2026-12-02T10:00:00.000Z")),
            new KeyValue(key, cf, Bytes.toBytes(VsearchHitsTable.UDB_VERSION), Bytes.toBytes("udb1")),
            new KeyValue(key, cf, Bytes.toBytes(VsearchHitsTable.VSEARCH_VERSION), Bytes.toBytes("2.30")));
    return Result.create(cells);
  }

  @Test
  void getUsesSaltedRowKeyAndMapsCells() throws Exception {
    when(table.get(any(Get.class))).thenReturn(row(ID, "1", HITS_JSON));

    Optional<SequenceHits> hits = store.get(ID);

    ArgumentCaptor<Get> get = ArgumentCaptor.forClass(Get.class);
    verify(table).get(get.capture());
    // same key the Spark exporter writes: zero padded salt, ':', id
    String key = Bytes.toString(get.getValue().getRow());
    assertEquals(salt.saltToString(ID), key);
    assertTrue(key.matches("\\d{2}:" + ID));

    assertTrue(hits.isPresent());
    SequenceHits h = hits.get();
    assertEquals(ID, h.nucleotideSequenceID());
    assertEquals(1, h.hitCount());
    assertEquals("udb1", h.udbVersion());
    assertEquals("2.30", h.vsearchVersion());
    assertEquals("2026-12-02T10:00:00.000Z", h.runTs());
    assertEquals("Insecta", h.hits().get(0).get("class").asText());
  }

  @Test
  void missingRowIsEmpty() throws Exception {
    when(table.get(any(Get.class))).thenReturn(Result.EMPTY_RESULT);
    assertTrue(store.get(ID).isEmpty());
  }

  @Test
  void getAllDeduplicatesAndSkipsMissing() throws Exception {
    String other = "92eb5ffee6ae2fec3ad71c777531578f";
    when(table.get(anyList()))
        .thenReturn(new Result[] {row(ID, "0", "[]"), Result.EMPTY_RESULT});

    Map<String, SequenceHits> found = store.getAll(List.of(ID, other, ID));

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Get>> gets = ArgumentCaptor.forClass(List.class);
    verify(table).get(gets.capture());
    assertEquals(2, gets.getValue().size());
    assertEquals(1, found.size());
    assertEquals(0, found.get(ID).hitCount());
    assertEquals(0, found.get(ID).hits().size());
  }
}
