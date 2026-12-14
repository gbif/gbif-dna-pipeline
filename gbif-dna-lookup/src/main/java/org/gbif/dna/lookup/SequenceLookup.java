package org.gbif.dna.lookup;

import org.gbif.dna.core.SequenceProcessor;
import org.gbif.dna.core.hbase.ModulusSalt;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;

import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Entry point for using the lookup in-process, without the web service: builds a {@link
 * SequenceLookupService} over the vsearch hits table and owns its HBase connection.
 *
 * <pre>{@code
 * try (SequenceLookup lookup =
 *     SequenceLookup.builder()
 *         .zookeeperQuorum("zk1:2181,zk2:2181")
 *         .table("prod_dna_vsearch_hits")
 *         .saltModulus(30)
 *         .build()) {
 *   SequenceLookupService service = lookup.service();
 *   LookupResponse bySequence = service.lookup("ACGT...");
 *   List<LookupResponse> byIds = service.byIds(List.of("3f2a..."));
 * }
 * }</pre>
 *
 * <p>Create one instance and share it: the connection is heavyweight to open, thread-safe, and
 * {@link #service()} may be called from any number of threads. Close it when done.
 */
public final class SequenceLookup implements AutoCloseable {

  private final Connection connection;
  private final boolean ownsConnection;
  private final TableName table;
  private final SequenceLookupService service;

  private SequenceLookup(Builder b) throws IOException {
    Objects.requireNonNull(b.table, "table is required");
    if (b.saltModulus <= 0) {
      throw new IllegalArgumentException("saltModulus is required and must be > 0");
    }
    this.table = TableName.valueOf(b.table);
    this.ownsConnection = b.connection == null;
    this.connection = ownsConnection ? ConnectionFactory.createConnection(configuration(b)) : b.connection;
    VsearchHitsStore store =
        new HBaseVsearchHitsStore(
            connection,
            table,
            new ModulusSalt(b.saltModulus),
            b.objectMapper != null ? b.objectMapper : new ObjectMapper());
    this.service =
        new SequenceLookupService(
            b.sequenceProcessor != null ? b.sequenceProcessor : new SequenceProcessor(), store);
  }

  public static Builder builder() {
    return new Builder();
  }

  /** The thread-safe lookup service. */
  public SequenceLookupService service() {
    return service;
  }

  /** The underlying connection, e.g. for health checks; do not close it, close this instead. */
  public Connection connection() {
    return connection;
  }

  public TableName table() {
    return table;
  }

  /** Closes the HBase connection, unless it was passed in with {@link Builder#connection}. */
  @Override
  public void close() throws IOException {
    if (ownsConnection) {
      connection.close();
    }
  }

  private static Configuration configuration(Builder b) {
    Configuration conf = b.baseConfiguration != null ? b.baseConfiguration : HBaseConfiguration.create();
    if (b.zookeeperQuorum != null && !b.zookeeperQuorum.isBlank()) {
      conf.set("hbase.zookeeper.quorum", b.zookeeperQuorum);
    }
    if (b.znodeParent != null && !b.znodeParent.isBlank()) {
      conf.set("zookeeper.znode.parent", b.znodeParent);
    }
    b.clientSettings.forEach(conf::set);
    return conf;
  }

  public static final class Builder {
    private String zookeeperQuorum;
    private String znodeParent;
    private String table;
    private int saltModulus;
    private final Map<String, String> clientSettings = new LinkedHashMap<>();
    private Configuration baseConfiguration;
    private Connection connection;
    private SequenceProcessor sequenceProcessor;
    private ObjectMapper objectMapper;

    private Builder() {}

    /** HBase ZooKeeper quorum, e.g. {@code zk1:2181,zk2:2181}; or use an hbase-site.xml on the classpath. */
    public Builder zookeeperQuorum(String zookeeperQuorum) {
      this.zookeeperQuorum = zookeeperQuorum;
      return this;
    }

    /** Optional HBase znode, e.g. {@code /hbase}. */
    public Builder znodeParent(String znodeParent) {
      this.znodeParent = znodeParent;
      return this;
    }

    /** The table written by VsearchHitsHBaseJob, e.g. {@code prod_dna_vsearch_hits}. Required. */
    public Builder table(String table) {
      this.table = table;
      return this;
    }

    /** Must equal the {@code --salt-modulus} the table was written with (its region count). Required. */
    public Builder saltModulus(int saltModulus) {
      this.saltModulus = saltModulus;
      return this;
    }

    /** An HBase client setting, e.g. {@code hbase.rpc.timeout}; applied after the quorum. */
    public Builder clientSetting(String key, String value) {
      this.clientSettings.put(key, value);
      return this;
    }

    /** Settings to start from instead of {@code HBaseConfiguration.create()}. */
    public Builder configuration(Configuration configuration) {
      this.baseConfiguration = configuration;
      return this;
    }

    /**
     * Reuse an existing connection instead of opening one; the caller keeps ownership and must
     * close it. Quorum, znode and client settings are then ignored.
     */
    public Builder connection(Connection connection) {
      this.connection = connection;
      return this;
    }

    /** Defaults to {@code new SequenceProcessor()}, the cleaning the pipeline uses for the ids. */
    public Builder sequenceProcessor(SequenceProcessor sequenceProcessor) {
      this.sequenceProcessor = sequenceProcessor;
      return this;
    }

    /** Used to parse the stored hits JSON; defaults to {@code new ObjectMapper()}. */
    public Builder objectMapper(ObjectMapper objectMapper) {
      this.objectMapper = objectMapper;
      return this;
    }

    /** Opens the HBase connection (unless one was given). */
    public SequenceLookup build() throws IOException {
      return new SequenceLookup(this);
    }
  }
}
