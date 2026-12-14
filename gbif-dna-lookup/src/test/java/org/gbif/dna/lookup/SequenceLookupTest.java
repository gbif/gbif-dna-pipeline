package org.gbif.dna.lookup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.gbif.dna.core.hbase.ModulusSalt;

import java.util.List;

import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class SequenceLookupTest {

  private static final String ID = "0cc175b9c0f1b6a831c399e269772661";

  @Test
  void givenConnectionIsUsedWithTheSaltAndNotClosed() throws Exception {
    Connection connection = mock(Connection.class);
    Table table = mock(Table.class);
    when(connection.getTable(any(TableName.class))).thenReturn(table);
    when(table.get(anyList())).thenReturn(new Result[] {Result.EMPTY_RESULT});

    try (SequenceLookup lookup =
        SequenceLookup.builder().connection(connection).table("prod_dna_vsearch_hits").saltModulus(30).build()) {
      assertEquals("prod_dna_vsearch_hits", lookup.table().getNameAsString());
      List<LookupResponse> r = lookup.service().byIds(List.of(ID));
      assertFalse(r.get(0).found());
    }

    verify(connection).getTable(TableName.valueOf("prod_dna_vsearch_hits"));
    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Get>> gets = ArgumentCaptor.forClass(List.class);
    verify(table).get(gets.capture());
    assertEquals(new ModulusSalt(30).saltToString(ID), Bytes.toString(gets.getValue().get(0).getRow()));
    verify(connection, never()).close();
  }

  @Test
  void tableAndModulusAreRequired() {
    Connection connection = mock(Connection.class);
    assertThrows(NullPointerException.class, () -> SequenceLookup.builder().connection(connection).saltModulus(30).build());
    assertThrows(IllegalArgumentException.class, () -> SequenceLookup.builder().connection(connection).table("t").build());
  }
}
