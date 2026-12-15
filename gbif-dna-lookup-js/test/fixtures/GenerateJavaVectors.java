import org.gbif.dna.core.SequenceProcessor;
import org.gbif.dna.core.hbase.ModulusSalt;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/**
 * Writes java-vectors.json: SequenceProcessor results and ModulusSalt row keys computed by the Java,
 * which the TypeScript tests must reproduce exactly. Regenerate after changing gbif-dna-core:
 *
 * <pre>
 * mvn -pl gbif-dna-core -am -DskipTests package
 * java -cp gbif-dna-core/target/gbif-dna-core-*.jar \
 *   gbif-dna-lookup-js/test/fixtures/GenerateJavaVectors.java > gbif-dna-lookup-js/test/fixtures/java-vectors.json
 * </pre>
 */
public class GenerateJavaVectors {

  static final int[] MODULI = {1, 7, 10, 30, 100, 1000};

  public static void main(String[] args) {
    List<String> inputs = new ArrayList<>(List.of(
        "",
        "   ",
        "ACGTACGTACGTACGTAAACCCGGGTTT",
        ">seq1 some description\nacgtacgtac-gtacgtaaac  ccgggu\nuu\n",
        "acgt acgt\tacgt\nacgtACGTACGT",
        "ACGT-ACGT..ACGT-ACGTACGT",
        "ACGTUACGTU?ACGTUACGTUACGU",
        "ACGTACGTNNNNNNNNNNNNNNACGTACGTNNNNNNNNNACGTACGT",
        "THISISMYGBIFSEQUENCEACGTACGTACGTNNNNNENDOFSEQUENCE",
        "THISISNOTDNASEQ",
        "ACGTACGTUNMERGEDACGTACGT",
        "ACGTACGTACGTRYSWKMBDHVNACGTACGT",
        "ACGTACGTACGTXXACGTACGTACGT",
        "NNNNNNNNNNACGTACGTACGTNNNNNNNNNN",
        "---...",
        "acgtacgt acgtacgt",
        "ACGTACGT\u000BACGTACGT\fACGT\rACGT",
        "ACGTACGTACGTACGTéACGT",
        "GGGGGGGGCCCCCCCC",
        "ACGTACGT?????????ACGTACGT"));

    // random sequences over a messy alphabet, fixed seed so the file is stable
    Random rnd = new Random(42);
    String alphabet = "ACGTACGTACGTACGTUNNNN-. \nacgtRYKM?X";
    for (int i = 0; i < 300; i++) {
      int len = rnd.nextInt(400);
      StringBuilder sb = new StringBuilder(len);
      for (int j = 0; j < len; j++) {
        sb.append(alphabet.charAt(rnd.nextInt(alphabet.length())));
      }
      inputs.add(sb.toString());
    }

    SequenceProcessor processor = new SequenceProcessor();
    StringBuilder out = new StringBuilder("{\n  \"sequences\": [\n");
    for (int i = 0; i < inputs.size(); i++) {
      SequenceProcessor.Result r = processor.processOneSequence(inputs.get(i));
      out.append("    {")
          .append("\"input\":").append(str(inputs.get(i)))
          .append(",\"sequence\":").append(str(r.sequence()))
          .append(",\"sequenceLength\":").append(r.sequenceLength())
          .append(",\"nonIupacFraction\":").append(r.nonIupacFraction())
          .append(",\"nonACGTNFraction\":").append(r.nonACGTNFraction())
          .append(",\"nFraction\":").append(r.nFraction())
          .append(",\"nRunsCapped\":").append(r.nRunsCapped())
          .append(",\"gcContent\":").append(r.gcContent())
          .append(",\"naturalLanguageDetected\":").append(r.naturalLanguageDetected())
          .append(",\"endsTrimmed\":").append(r.endsTrimmed())
          .append(",\"gapsOrWhitespaceRemoved\":").append(r.gapsOrWhitespaceRemoved())
          .append(",\"nucleotideSequenceID\":").append(str(r.nucleotideSequenceID()))
          .append(",\"invalid\":").append(r.invalid())
          .append("}")
          .append(i < inputs.size() - 1 ? ",\n" : "\n");
    }
    out.append("  ],\n  \"salts\": [\n");

    List<String> keys = new ArrayList<>(List.of(
        "", "a", "0cc175b9c0f1b6a831c399e269772661", "92eb5ffee6ae2fec3ad71c777531578f",
        "é中🧬", "a very long key that overflows the int hash many times over"));
    for (int i = 0; i < 200; i++) {
      keys.add(String.format("%032x", new java.math.BigInteger(128, rnd)));
    }
    for (int i = 0; i < keys.size(); i++) {
      String key = keys.get(i);
      out.append("    {\"key\":").append(str(key)).append(",\"hashCode\":").append(key.hashCode()).append(",\"rowKeys\":{");
      for (int m = 0; m < MODULI.length; m++) {
        out.append(m > 0 ? "," : "")
            .append("\"").append(MODULI[m]).append("\":")
            .append(str(new ModulusSalt(MODULI[m]).saltToString(key)));
      }
      out.append("}}").append(i < keys.size() - 1 ? ",\n" : "\n");
    }
    out.append("  ]\n}\n");
    System.out.print(out);
  }

  static String str(String s) {
    if (s == null) {
      return "null";
    }
    StringBuilder sb = new StringBuilder("\"");
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      if (c == '"' || c == '\\') {
        sb.append('\\').append(c);
      } else if (c < 0x20 || c > 0x7e) {
        sb.append(String.format("\\u%04x", (int) c));
      } else {
        sb.append(c);
      }
    }
    return sb.append('"').toString();
  }
}
