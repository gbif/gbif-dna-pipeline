package org.gbif.dna.identification;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import java.util.Map;
import org.gbif.nameparser.api.Rank;

/**
 * The deepest rank at which a set of tied or competing references agree.
 *
 * <p>{@code agreed} carries the ranks ABOVE the consensus as the members actually agreed
 * on them, not as whichever member sorted first states them. Sources differ in which
 * ranks they fill, so inheriting the upper ranks from the best hit can produce a match
 * that names a phylum in taxonRank while its phylum column is empty — which then loses
 * its rank cap to domain and its gene priority to the default list.
 *
 * <p>{@code agreed} is also ON THE WIRE, inside {@code diagnostics.demotedTo}, as the
 * lowercase rank map the JS writes. It is worth having there: it is the only place a
 * reader can see what the contradicting sequences DID agree on, as opposed to the single
 * rank the demotion settled at.
 */
@JsonPropertyOrder({"rank", "name", "agreed"})
public record Consensus(Rank rank, String name, @JsonIgnore Lineage agreed) {

  @JsonProperty("rank")
  public String rankWire() {
    return Ranks.wire(rank);
  }

  @JsonProperty("agreed")
  public Map<String, String> agreedWire() {
    return agreed == null ? Map.of() : agreed.toWire();
  }
}
