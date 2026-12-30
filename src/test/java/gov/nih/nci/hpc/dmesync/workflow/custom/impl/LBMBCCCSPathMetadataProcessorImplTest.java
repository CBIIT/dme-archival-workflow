package gov.nih.nci.hpc.dmesync.workflow.custom.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import gov.nih.nci.hpc.dmesync.domain.StatusInfo;
import gov.nih.nci.hpc.dmesync.domain.DocConfig;
import gov.nih.nci.hpc.dmesync.exception.DmeSyncMappingException;
import gov.nih.nci.hpc.dto.datamanagement.v2.HpcDataObjectRegistrationRequestDTO;

class LBMBCCCSPathMetadataProcessorImplTest {

	@TempDir
	Path directory;

	private final LBMBCCCSPathMetadataProcessorImpl processor = new LBMBCCCSPathMetadataProcessorImpl();

	private StatusInfo status(String doc, String runId) {
		StatusInfo object = new StatusInfo();
		object.setDoc(doc);
		object.setRunId(runId);
		return object;
	}

	@Test
	void reusesResultsOnlyForTheSameDocRunAndDirectory() throws Exception {
		Path first = Files.createDirectory(directory.resolve("first"));
		Path second = Files.createDirectory(directory.resolve("second"));
		Files.createDirectory(first.resolve("CDK6_Q00534_and_A1CF_P00001"));
		Files.createDirectory(first.resolve("CDK6_Q00534_and_A1CF_Q9NQ94"));
		Files.createDirectory(first.resolve("CDK60_Q00000_and_A1BG_P04217"));
		Files.createDirectory(first.resolve("CDK6_logs"));
		Files.createFile(first.resolve("CDK6_Q00534_and_file"));
		Files.createDirectory(second.resolve("CDK6_Q00534_and_other"));
		StatusInfo object = status("lbmb", "run1");

		assertEquals(new LBMBCCCSPathMetadataProcessorImpl.PredictionDetails("Q00534", 2),
				processor.getPredictionDetails(object, first, "CDK6"));
		Files.createDirectory(first.resolve("CDK6_Q00534_and_new"));
		assertEquals(2, processor.getPredictionDetails(object, first, "CDK6").count());
		assertEquals(1, processor.getPredictionDetails(object, second, "CDK6").count());
		assertEquals(3, processor.getPredictionDetails(status("lbmb", "run2"), first, "CDK6").count());
		assertEquals(3, processor.getPredictionDetails(status("other", "run1"), first, "CDK6").count());
		assertEquals(3, processor.getPredictionDetails(status("lbmb", null), first, "CDK6").count());
	}

	@Test
	void doesNotCacheFailures() throws Exception {
		StatusInfo object = status("lbmb", "run1");
		assertThrows(DmeSyncMappingException.class, () -> processor.getPredictionDetails(object, directory, "CDK6"));
		Files.createDirectory(directory.resolve("CDK6_Q00534_and_first"));
		Files.createDirectory(directory.resolve("CDK6_P00001_and_second"));
		assertThrows(DmeSyncMappingException.class, () -> processor.getPredictionDetails(object, directory, "CDK6"));
		Files.delete(directory.resolve("CDK6_P00001_and_second"));
		assertEquals(1, processor.getPredictionDetails(object, directory, "CDK6").count());
		assertThrows(IOException.class,
				() -> processor.getPredictionDetails(object, directory.resolve("missing"), "CDK6"));
	}

	@Test
	void tarRequestsUseCachedPredictionMetadata() throws Exception {
		Path parent = Files.createDirectory(directory.resolve("ALPHAPULLDOWN_CYCD1_ALL"));
		Path prediction = Files.createDirectory(parent.resolve("pulldown_models_CDK6"));
		Files.createDirectory(prediction.resolve("CDK6_Q00534_and_first"));
		processor.metadataMap = Map.of(prediction.toString(),
				Map.of("data_owner", "Smith, Mary", "project_id", "project"));
		DocConfig.SourceConfig source = new DocConfig.SourceConfig(null, null, "/archive", 1);
		DocConfig config = new DocConfig(null, "lbmb", null, null, null, null, null, false, null, 0,
				null, null, source, null, null, null, null, null);
		StatusInfo object = status("lbmb", "run1");
		object.setOriginalFilePath(prediction.toString());
		object.setSourceFileName("batch1.tar");

		HpcDataObjectRegistrationRequestDTO first = processor.getMetaDataJson(object, config);
		Files.createDirectory(prediction.resolve("CDK6_Q00534_and_second"));
		object.setSourceFileName("batch2.tar");
		HpcDataObjectRegistrationRequestDTO second = processor.getMetaDataJson(object, config);
		for (HpcDataObjectRegistrationRequestDTO result : new HpcDataObjectRegistrationRequestDTO[] { first, second }) {
			var entries = result.getParentCollectionsBulkMetadataEntries().getPathsMetadataEntries().get(2)
					.getPathMetadataEntries();
			assertEquals("Q00534", entries.get(2).getValue());
			assertEquals("1", entries.get(3).getValue());
		}
	}
}
