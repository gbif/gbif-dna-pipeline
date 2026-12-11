package org.gbif.dna.ws.store;

import org.gbif.dna.core.hbase.ModulusSalt;
import org.gbif.dna.core.hbase.VsearchHitsTable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

/** Point lookups on the salted table written by VsearchHitsHBaseJob. */
public class HBaseVsearchHitsStore implements VsearchHitsStore {

  private static final byte[] CF = Bytes.toBytes(VsearchHitsTable.COLUMN_FAMILY);
  private static final byte[] Q_HIT_COUNT = Bytes.toBytes(VsearchHitsTable.HIT_COUNT);
  private static final byte[] Q_HITS = Bytes.toBytes(VsearchHitsTable.HITS);
  private static final byte[] Q_RUN_TS = Bytes.toBytes(VsearchHitsTable.RUN_TS);
  private static final byte[] Q_UDB_VERSION = Bytes.toBytes(VsearchHitsTable.UDB_VERSION);
  private static final byte[] Q_VSEARCH_VERSION = Bytes.toBytes(VsearchHitsTable.VSEARCH_VERSION);

  private final Connection connection;
  private final TableName tableName;
  private final ModulusSalt salt;
  private final ObjectMapper objectMapper;

  public HBaseVsearchHitsStore(
      Connection connection, TableName tableName, ModulusSalt salt, ObjectMapper objectMapper) {
    this.connection = connection;
    this.tableName = tableName;
    this.salt = salt;
    this.objectMapper = objectMapper;
  }

  @Override
  public Optional<SequenceHits> get(String nucleotideSequenceID) {
    try (Table table = connection.getTable(tableName)) {
      return Optional.ofNullable(toHits(nucleotideSequenceID, table.get(toGet(nucleotideSequenceID))));
    } catch (IOException e) {
      throw new UncheckedIOException("HBase lookup failed for " + nucleotideSequenceID, e);
    }
  }

  @Override
  public Map<String, SequenceHits> getAll(Collection<String> nucleotideSequenceIDs) {
    List<String> ids = new ArrayList<>(new LinkedHashSet<>(nucleotideSequenceIDs));
    Map<String, SequenceHits> found = new LinkedHashMap<>();
    if (ids.isEmpty()) {
      return found;
    }
    List<Get> gets = ids.stream().map(this::toGet).toList();
    try (Table table = connection.getTable(tableName)) {
      Result[] results = table.get(gets); // one multi-get, results in request order
      for (int i = 0; i < results.length; i++) {
        SequenceHits hits = toHits(ids.get(i), results[i]);
        if (hits != null) {
          found.put(ids.get(i), hits);
        }
      }
      return found;
    } catch (IOException e) {
      throw new UncheckedIOException("HBase multi-get failed for " + ids.size() + " ids", e);
    }
  }

  /** The salted row key, identical to the one VsearchHitsHBaseExporter writes. */
  byte[] rowKey(String nucleotideSequenceID) {
    return salt.salt(nucleotideSequenceID);
  }

  private Get toGet(String nucleotideSequenceID) {
    return new Get(rowKey(nucleotideSequenceID)).addFamily(CF);
  }

  /** @return the hits in the row, or null for a missing row */
  SequenceHits toHits(String nucleotideSequenceID, Result result) {
    if (result == null || result.isEmpty()) {
      return null;
    }
    String hitCount = string(result, Q_HIT_COUNT);
    String hits = string(result, Q_HITS);
    try {
      return new SequenceHits(
          nucleotideSequenceID,
          hitCount == null ? 0 : Integer.parseInt(hitCount),
          string(result, Q_UDB_VERSION),
          string(result, Q_VSEARCH_VERSION),
          string(result, Q_RUN_TS),
          objectMapper.readTree(hits == null ? "[]" : hits));
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Invalid hits JSON for " + nucleotideSequenceID, e);
    }
  }

  private static String string(Result result, byte[] qualifier) {
    byte[] value = result.getValue(CF, qualifier);
    return value == null ? null : Bytes.toString(value);
  }
}
