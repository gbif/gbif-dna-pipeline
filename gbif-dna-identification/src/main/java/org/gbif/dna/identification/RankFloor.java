package org.gbif.dna.identification;

import java.util.Locale;

/**
 * An identity floor for one rank: a percentage, or "this rank is never asserted".
 *
 * <p>This is where Java buys something the JavaScript cannot have. There, a floor is
 * whatever JSON held, so the resolver has to defend itself at request time:
 *
 * <blockquote>Any other non-number would compare false against every identity and so act
 * as a silent {@code never} — a typo that quietly stops a rank from ever being asserted.
 * Refuse it instead.</blockquote>
 *
 * <p>Here a malformed floor fails when the configuration binds, at startup, instead of
 * on the first occurrence that happens to reach that rank.
 *
 * <p>The distinction survives into the output: {@link #wire()} gives a number or the
 * string {@code "never"}, and the remarks are worded differently for each — "below the
 * 97% floor" next to an identity of 100 is what that wording exists to avoid.
 */
public sealed interface RankFloor {

  String NEVER = "never";

  /** A number for a threshold, the string "never" otherwise. Nulls never reach here. */
  Object wire();

  /** Does {@code identity} clear this floor? Never-floors are cleared by nothing. */
  boolean clearedBy(double identity);

  record Threshold(double percent) implements RankFloor {
    @Override public Object wire() {
      return percent == Math.rint(percent) ? (Object) (long) percent : (Object) percent;
    }
    @Override public boolean clearedBy(double identity) {
      return Double.isFinite(identity) && identity >= percent;
    }
  }

  enum Never implements RankFloor {
    NEVER_ASSERTED;
    @Override public Object wire() { return NEVER; }
    @Override public boolean clearedBy(double identity) { return false; }
  }

  /**
   * Binds a configured value. Accepts a number or {@code "never"} and rejects everything
   * else by name, so a typo is a startup failure rather than a silent never.
   */
  static RankFloor parse(String raw) {
    if (raw == null || raw.isBlank()) {
      throw new IllegalArgumentException("a rank floor must be a number or \"" + NEVER + "\", got blank");
    }
    String value = raw.trim();
    if (NEVER.equalsIgnoreCase(value)) return Never.NEVER_ASSERTED;
    try {
      double percent = Double.parseDouble(value);
      if (!Double.isFinite(percent)) throw new NumberFormatException(value);
      return new Threshold(percent);
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(
          "a rank floor must be a number or \"" + NEVER + "\", got \"" + value + "\"", e);
    }
  }

  /** For reading a floor out of parsed JSON, where it arrives already typed. */
  static RankFloor of(Object raw) {
    if (raw instanceof Number n) return new Threshold(n.doubleValue());
    if (raw instanceof String s && NEVER.equalsIgnoreCase(s.trim())) return Never.NEVER_ASSERTED;
    return parse(raw == null ? null : String.valueOf(raw).toLowerCase(Locale.ROOT));
  }
}
