package gov.nih.nci.hpc.dmesync.util;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import java.io.FileInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveInputStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
class TarUtilTest {
  @TempDir
  Path tempDir;
  @AfterEach
  void clearTarContext() {
    TarTaskContext.clear();
  }
  @Test
  void tarIncludesEmptyDirectoriesWhenConfiguredAndRespectsExclusions() throws Exception {
    Path source = createSourceTree();
    Path archive = tempDir.resolve("included.tar");
    TarUtil.tar(archive.toString(), Arrays.asList("excluded"), false, true, source.toFile());
    List<String> entries = readEntries(archive);
    assertTrue(entries.contains("./source/empty/"));
    assertTrue(entries.contains("./source/non-empty/file.txt"));
    assertFalse(entries.stream().anyMatch(entry -> entry.contains("excluded")));
  }
  @Test
  void tarOmitsEmptyDirectoryEntriesWhenNotConfiguredButKeepsFiles() throws Exception {
    Path source = createSourceTree();
    Path archive = tempDir.resolve("omitted.tar");
    TarUtil.tar(archive.toString(), Arrays.asList("excluded"), false, false, source.toFile());
    List<String> entries = readEntries(archive);
    assertFalse(entries.contains("./source/empty/"));
    assertTrue(entries.contains("./source/non-empty/file.txt"));
    assertFalse(entries.stream().anyMatch(entry -> entry.contains("excluded")));
    assertTrue(TarTaskContext.getEmptyDirectories().stream()
        .anyMatch(directory -> directory.toPath().endsWith("empty")));
    assertFalse(TarTaskContext.getEmptyDirectories().stream()
        .anyMatch(directory -> directory.toPath().toString().contains("excluded")));
  }
  @Test
  void untarCreatesExplicitEmptyDirectoryEntries() throws Exception {
    Path source = createSourceTree();
    Path archive = tempDir.resolve("included.tar.gz");
    Path extracted = tempDir.resolve("extracted");
    TarUtil.targz(archive.toString(), Arrays.asList("excluded"), false, true, source.toFile());
    TarUtil.untar(archive.toString(), extracted.toFile());
    assertTrue(Files.isDirectory(extracted.resolve("source/empty")));
    assertTrue(Files.exists(extracted.resolve("source/non-empty/file.txt")));
    assertFalse(Files.exists(extracted.resolve("source/excluded")));
  }
  @Test
  void tarExcludesFilesMatchingConfiguredGlobPatterns() throws Exception {
    Path source = createSourceTree();
    Files.writeString(source.resolve("batch.slurm"), "scheduler");
    Files.writeString(source.resolve("nested/.DS_Store"), "metadata");
    Files.writeString(source.resolve("nested/run.stderr"), "stderr");
    Files.writeString(source.resolve("nested/run.stdout"), "stdout");
    Files.writeString(source.resolve("nested/run.outs"), "outs");
    Files.writeString(source.resolve("nested/run.log"), "log");
    Files.writeString(source.resolve("nested/test"), "test");
    Path archive = tempDir.resolve("filtered.tar");
    List<String> patterns = Arrays.asList("**/*slurm", "**/*DS_Store", "**/*log", "**/*test",
        "**/*stderr", "**/*stdout", "**/*outs");
    TarUtil.tar(archive.toString(), Arrays.asList("excluded"), patterns, false, false, source.toFile());
    List<String> entries = readEntries(archive);
    assertTrue(entries.contains("./source/non-empty/file.txt"));
    assertFalse(entries.stream().anyMatch(entry -> entry.endsWith(".slurm") || entry.endsWith(".DS_Store")
        || entry.endsWith(".log") || entry.endsWith("/test") || entry.endsWith(".stderr")
        || entry.endsWith(".stdout") || entry.endsWith(".outs")));
    assertEquals(1, TarUtil.countRegularFilesRecursively(Arrays.asList(source.toFile()),
        Arrays.asList("excluded"), patterns));
    Path directFileArchive = tempDir.resolve("direct-file.tar");
    TarUtil.tar(directFileArchive.toString(), null, patterns, false, false,
        source.resolve("batch.slurm").toFile());
    assertTrue(readEntries(directFileArchive).isEmpty());
  }
  private Path createSourceTree() throws Exception {
    Path source = Files.createDirectory(tempDir.resolve("source"));
    Files.createDirectory(source.resolve("empty"));
    Files.createDirectories(source.resolve("non-empty"));
    Files.writeString(source.resolve("non-empty/file.txt"), "file");
    Files.createDirectories(source.resolve("excluded/empty"));
    return source;
  }
  private List<String> readEntries(Path archive) throws Exception {
    List<String> entries = new ArrayList<>();
    try (TarArchiveInputStream input = new TarArchiveInputStream(new FileInputStream(archive.toFile()))) {
      TarArchiveEntry entry;
      while ((entry = input.getNextTarEntry()) != null) {
        entries.add(entry.getName());
      }
    }
    return entries;
  }
}