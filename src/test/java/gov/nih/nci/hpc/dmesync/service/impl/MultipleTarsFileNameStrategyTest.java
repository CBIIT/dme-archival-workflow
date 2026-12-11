package gov.nih.nci.hpc.dmesync.service.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import java.io.File;
import java.util.Arrays;
import java.util.Collections;
import org.junit.jupiter.api.Test;
import gov.nih.nci.hpc.dmesync.exception.DmeSyncWorkflowException;
import gov.nih.nci.hpc.dmesync.service.MultipleTarsFileNameStrategy;

class MultipleTarsFileNameStrategyTest {
  @Test
  void missingStrategyPreservesLegacyNames() throws Exception {
    MultipleTarsFileNameStrategy strategy = MultipleTarsFileNameStrategy.fromConfig(null);
    assertEquals("dataset_part_2_of_3.tar",
        strategy.createTarFileName("dataset", Collections.emptyList(), 2, 3));
  }
  @Test
  void folderRangeUsesTheFirstAndLastFolderLabels() throws Exception {
    MultipleTarsFileNameStrategy strategy = MultipleTarsFileNameStrategy.fromConfig("folder-range");
    assertEquals("CDK6_Q00534-A1BG-ACTA1.tar",
        strategy.createTarFileName("unused",
            Arrays.asList(new File("CDK6_Q00534_and_A1BG_P04217"),
                new File("CDK6_Q00534_and_ACTA1_P68133")),
            1, 1));
  }
  @Test
  void folderRangeAcceptsQAccessionIds() throws Exception {
    MultipleTarsFileNameStrategy strategy = MultipleTarsFileNameStrategy.FOLDER_RANGE;
    assertEquals("CDK6_Q00534-A1CF-A1CF.tar",
        strategy.createTarFileName("unused",
            Arrays.asList(new File("CDK6_Q00534_and_A1CF_Q9NQ94"),
                new File("CDK6_Q00534_and_A1CF_Q9NQ94")),
            1, 1));
  }
  @Test
  void folderRangeSortsAlphabeticallyBeforeSelectingRangeEndpoints() throws Exception {
    MultipleTarsFileNameStrategy strategy = MultipleTarsFileNameStrategy.FOLDER_RANGE;
    File[] files = {
        new File("CDK6_Q00534_and_ACTA1_P68133"),
        new File("CDK6_Q00534_and_A1BG_P04217")
    };
    strategy.sortFiles(files);
    assertEquals("CDK6_Q00534-A1BG-ACTA1.tar",
        strategy.createTarFileName("unused", Arrays.asList(files), 1, 1));
  }
  @Test
  void folderRangeRejectsBatchesWithDifferentPrefixes() {
    MultipleTarsFileNameStrategy strategy = MultipleTarsFileNameStrategy.FOLDER_RANGE;
    assertThrows(DmeSyncWorkflowException.class,
        () -> strategy.createTarFileName("unused",
            Arrays.asList(new File("CDK6_Q00534_and_A1BG_P04217"),
                new File("CDK7_Q00535_and_ACTA1_P68133")),
            1, 1));
  }
  @Test
  void unknownStrategyIsRejected() {
    assertThrows(DmeSyncWorkflowException.class,
        () -> MultipleTarsFileNameStrategy.fromConfig("unknown"));
  }
}
