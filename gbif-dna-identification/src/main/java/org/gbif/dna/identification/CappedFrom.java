package org.gbif.dna.identification;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import org.gbif.nameparser.api.Rank;

/**
 * What an identity cap gave up, and why. Serialises as exactly
 * {@code {rank, name, floor, identity}} — the four keys the JS emits, no more.
 *
 * <p>The two kinds of cap are worded and counted apart downstream, because "capped at
 * the rank its identity supports" is false of a policy cap, where the identity was never
 * consulted. {@link RankFloor} carries that as a type rather than a magic value, and
 * {@code floor} serialises to a number, the string {@code "never"}, or null.
 */
@JsonPropertyOrder({"rank", "name", "floor", "identity"})
public record CappedFrom(
    @JsonIgnore Rank rank, String name, @JsonIgnore RankFloor floor, double identity) {

  @com.fasterxml.jackson.annotation.JsonProperty("rank")
  public String rankWire() {
    return Ranks.wire(rank);
  }

  @com.fasterxml.jackson.annotation.JsonProperty("floor")
  public Object floorWire() {
    return floor == null ? null : floor.wire();
  }

  /** Not serialised: the JS emits four keys and the differential test holds us to that. */
  @JsonIgnore
  public boolean byPolicy() {
    return floor instanceof RankFloor.Never;
  }
}
