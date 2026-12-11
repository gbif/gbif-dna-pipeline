package org.gbif.dna.spark.hbase;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class HFileDirGuardTest {

  @TempDir File tmp;

  private final FileSystem fs = getLocal();

  private static FileSystem getLocal() {
    try {
      return FileSystem.getLocal(new Configuration());
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  private Path dir(String name, String... entries) throws IOException {
    File d = new File(tmp, name);
    d.mkdirs();
    for (String e : entries) {
      if (e.endsWith("/")) {
        new File(d, e).mkdirs();
      } else {
        Files.writeString(new File(d, e).toPath(), "x");
      }
    }
    return new Path(d.toURI());
  }

  @Test
  void previousOutputIsDeletable() throws IOException {
    Path p = dir("hfiles", "h/", "_SUCCESS", "_temporary/");
    assertDoesNotThrow(() -> VsearchHitsHBaseExporter.checkDeletable(fs, p));
  }

  @Test
  void emptyDirIsDeletable() throws IOException {
    Path p = dir("empty");
    assertDoesNotThrow(() -> VsearchHitsHBaseExporter.checkDeletable(fs, p));
  }

  @Test
  void otherDataIsNotDeletable() throws IOException {
    // e.g. a mistyped --hfile-dir pointing at a warehouse table
    Path p = dir("warehouse", "metadata/", "data/", "h/");
    assertThrows(IOException.class, () -> VsearchHitsHBaseExporter.checkDeletable(fs, p));
  }

  @Test
  void filesAndShallowPathsAreNotDeletable() throws IOException {
    Path parent = dir("parent", "file.txt");
    assertThrows(
        IOException.class,
        () -> VsearchHitsHBaseExporter.checkDeletable(fs, new Path(parent, "file.txt")));
    assertThrows(
        IOException.class, () -> VsearchHitsHBaseExporter.checkDeletable(fs, new Path("file:///tmp")));
  }
}
