package gov.nih.nci.hpc.dmesync.workflow.custom.impl;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;

import gov.nih.nci.hpc.dmesync.domain.DocConfig;
import gov.nih.nci.hpc.dmesync.domain.StatusInfo;
import gov.nih.nci.hpc.dmesync.domain.DocConfig.SourceConfig;
import gov.nih.nci.hpc.dmesync.domain.DocConfig.SourceRule;
import gov.nih.nci.hpc.dmesync.exception.DmeSyncMappingException;
import gov.nih.nci.hpc.dmesync.exception.DmeSyncWorkflowException;
import gov.nih.nci.hpc.dmesync.util.DmeMetadataBuilder;
import gov.nih.nci.hpc.dmesync.util.WorkflowConstants;
import gov.nih.nci.hpc.dmesync.workflow.DmeSyncPathMetadataProcessor;
import gov.nih.nci.hpc.domain.metadata.HpcBulkMetadataEntries;
import gov.nih.nci.hpc.domain.metadata.HpcBulkMetadataEntry;
import gov.nih.nci.hpc.dto.datamanagement.v2.HpcDataObjectRegistrationRequestDTO;

/**
 * LBMB CCCS Custom DME Path and Meta-data Processor Implementation konerum3
 *
 */
@Service("lbmb-cccs")
public class LBMBCCCSPathMetadataProcessorImpl extends AbstractPathMetadataProcessor
		implements DmeSyncPathMetadataProcessor {

	@Autowired
	private DmeMetadataBuilder dmeMetadataBuilder;

	private final Cache<PredictionKey, PredictionDetails> predictionDetailsCache = CacheBuilder.newBuilder()
			.maximumSize(10000).expireAfterAccess(24, TimeUnit.HOURS).build();

	private record PredictionKey(String doc, String runId, Path path) {}

	record PredictionDetails(String accession, long count) {}

	@Override
	public String getArchivePath(StatusInfo object, DocConfig config)
			throws DmeSyncMappingException, DmeSyncWorkflowException, IOException {
		logger.info("[PathMetadataTask] LBMB CCCS getArchivePath called");

		SourceConfig sourceConfig = config.getSourceConfig();
		SourceRule sourceRule = config.getSourceRule();
		// load the user metadata from the externally placed excel
		metadataMap = dmeMetadataBuilder.getMetadataMap(sourceRule.metadataFile, "path");

		// load the doc metadata model from the DME
		metaDataEntries = dmeMetadataBuilder.getDMEMetadataModel(sourceConfig.destinationBaseDir, config);

		String originalPath = object.getOriginalFilePath();
		String fileName = object.getSourceFileName();
		String archivePath = null;
		Path fullPath = Paths.get(originalPath);
		String metadataFilePathKey = getPathForMetadata(fullPath , fileName);
		String piCollectionName = getPiCollectionName(metadataFilePathKey);
		String projectCollectionName = getProjectcollectionName(fullPath, metadataFilePathKey);
		String predictionCollectionName = getPredictionCollectionName(fullPath);

		if (projectCollectionName != null && predictionCollectionName != null) {

			archivePath = sourceConfig.destinationBaseDir + "/PI_" + piCollectionName + "/Project_"
					+ projectCollectionName + "/" + predictionCollectionName;

			if (StringUtils.startsWithIgnoreCase(fileName, "OUTPUT")) {
				
				archivePath = archivePath + "/" + fileName;

			} else {
				
				archivePath = archivePath + "/Prediction_Outputs/" + fileName;
			}
		}

		if (archivePath == null) {
			String msg = messageService.get("VALIDATION_001");
			logger.error("Couldn't extract the DME Path for the source Path " + originalPath + " " + msg);
			throw new DmeSyncMappingException(msg);
		}

		// replace spaces with underscore
		archivePath = archivePath.replace(" ", "_");

		logger.info("Archive path for {} : {}", object.getOriginalFilePath(), archivePath);

		return archivePath;
	}

	@Override
	public HpcDataObjectRegistrationRequestDTO getMetaDataJson(StatusInfo object, DocConfig config)
			throws DmeSyncMappingException, DmeSyncWorkflowException, IOException {

		SourceConfig sourceConfig = config.getSourceConfig();
		HpcDataObjectRegistrationRequestDTO dataObjectRegistrationRequestDTO = new HpcDataObjectRegistrationRequestDTO();
		try {

			// find the metadataFilePathKey to use as key value for the metadata from file.
			String sourcePath = object.getOriginalFilePath();
			Path fullPath = Paths.get(sourcePath);
			String fileName = Paths.get(object.getSourceFileName()).getFileName().toString();
			String metadataFilePathKey = getPathForMetadata(fullPath , fileName);
			Path predictionFolderSourcePath = getPredictionCollectionPath(fullPath);
			String projectCollectionName = getProjectcollectionName(fullPath, metadataFilePathKey);

			// Add to HpcBulkMetadataEntries for path attributes
			HpcBulkMetadataEntries hpcBulkMetadataEntries = new HpcBulkMetadataEntries();

			// Add path metadata entries for "PI_XXX" collection

			String piCollectionName = getPiCollectionName(metadataFilePathKey);
			String piCollectionPath = sourceConfig.destinationBaseDir + "/PI_" + piCollectionName;
			HpcBulkMetadataEntry pathEntriesPI = buildPathEntries(piCollectionPath.replace(" ", "_"), "DataOwner_Lab",
					metadataFilePathKey, metaDataEntries);
			hpcBulkMetadataEntries.getPathsMetadataEntries().add(pathEntriesPI);

			// Add path metadata entries for "Project" collection
			String projectCollectionPath = piCollectionPath + "/Project_" + projectCollectionName;
			HpcBulkMetadataEntry pathEntriesProject = buildPathEntries(projectCollectionPath.replace(" ", "_"), "Project",
					metadataFilePathKey, metaDataEntries);
			hpcBulkMetadataEntries.getPathsMetadataEntries().add(pathEntriesProject);

			// Add path metadata entries for Prediction Collection

			String predictionCollectionName = getPredictionCollectionName(fullPath);
			String baitProtein = getBaitProtein(predictionFolderSourcePath);
			PredictionDetails predictionDetails = getPredictionDetails(object, predictionFolderSourcePath, baitProtein);
			String baitProteinAccession = predictionDetails.accession();
			logger.info("Extracted bait protein {} with accession {} from {}", baitProtein,
					baitProteinAccession, object.getOriginalFilePath());

			String predictionFolderPath = projectCollectionPath + "/" + predictionCollectionName;
			HpcBulkMetadataEntry pathEntriesPredictionFolder = new HpcBulkMetadataEntry();
			pathEntriesPredictionFolder.getPathMetadataEntries()
					.add(createPathEntry(COLLECTION_TYPE_ATTRIBUTE, "Prediction"));
			pathEntriesPredictionFolder.getPathMetadataEntries().add(createPathEntry("bait_protein", baitProtein));
			pathEntriesPredictionFolder.getPathMetadataEntries()
					.add(createPathEntry("bait_protein_accession", baitProteinAccession));
			pathEntriesPredictionFolder.getPathMetadataEntries()
			.add(createPathEntry("prediction_count", Long.toString(predictionDetails.count())));
			pathEntriesPredictionFolder.setPath(predictionFolderPath.replace(" ", "_"));
			hpcBulkMetadataEntries.getPathsMetadataEntries().add(pathEntriesPredictionFolder);

			
             if (!StringUtils.startsWithIgnoreCase(fileName, "OUTPUT")) {
            	 String outputFolderPath = predictionFolderPath + "/Prediction_Outputs/";
     			HpcBulkMetadataEntry pathEntriesOutputFolder = new HpcBulkMetadataEntry();
     			pathEntriesOutputFolder.getPathMetadataEntries()
     					.add(createPathEntry(COLLECTION_TYPE_ATTRIBUTE, "Folder"));
     			pathEntriesOutputFolder.setPath(outputFolderPath.replace(" ", "_"));
     			hpcBulkMetadataEntries.getPathsMetadataEntries().add(pathEntriesOutputFolder);

			} 
			// Set it to dataObjectRegistrationRequestDTO
			dataObjectRegistrationRequestDTO.setCreateParentCollections(true);
			dataObjectRegistrationRequestDTO.setGenerateUploadRequestURL(true);
			dataObjectRegistrationRequestDTO.setParentCollectionsBulkMetadataEntries(hpcBulkMetadataEntries);

			// Add object metadata
			dataObjectRegistrationRequestDTO.getMetadataEntries()
					.add(createPathEntry("object_name", Paths.get(fileName).toFile().getName()));
			dataObjectRegistrationRequestDTO.getMetadataEntries()
					.add(createPathEntry("source_path", object.getOriginalFilePath()));

		} finally {

		}
		logger.info("LBMB CCCS lab custom DmeSyncPathMetadataProcessor getMetaDataJson for object {}", object.getId());
		return dataObjectRegistrationRequestDTO;
	}

	/**
	 * Utility to extract the directory name that follows directly after the given
	 * parent folder. E.g., for path /a/b/c/d.txt and parentName = "b", returns "c".
	 */
	private String getCollectionNameFromParent(Path fullFilePath, String parentName) {

		logger.info("Full File Path = {}", fullFilePath);
		int count = fullFilePath.getNameCount();
		for (int i = 0; i <= count; i++) {
			if (fullFilePath.getParent() != null && Files.isDirectory(fullFilePath.getParent())
					&& StringUtils.equals(fullFilePath.getParent().getFileName().toString(), parentName)) {
				return Files.isDirectory(fullFilePath) ? fullFilePath.getFileName().toString() : null;
			}
			fullFilePath = fullFilePath.getParent();
		}
		return null;
	}
	
	private Path getCollectionPathFromParent(Path fullFilePath, String parentName) {

		logger.info("Full File Path = {}", fullFilePath);
		int count = fullFilePath.getNameCount();
		for (int i = 0; i <= count; i++) {
			if (fullFilePath.getParent() != null && Files.isDirectory(fullFilePath.getParent())
					&& StringUtils.equals(fullFilePath.getParent().getFileName().toString(), parentName)) {
				return Files.isDirectory(fullFilePath) ? fullFilePath: null;
			}
			fullFilePath = fullFilePath.getParent();
		}
		return null;
	}

	private String getProjectcollectionName(Path fullPath, String metadataFilePathKey) {
		String projectCollectionName = null;
		projectCollectionName = getAttrValueFromMetadataMap(metadataFilePathKey, "project_id");
		logger.info("projectCollectionName: {}", projectCollectionName);
		return projectCollectionName;

	}

	// if /data/tuvikenej2/ALPHAPULLDOWN_CYCD1_ALL/pulldown_models_CDK6 then the
	// predictionCollectionName is pulldown_models_CDK6
	private String getPredictionCollectionName(Path fullPath) {

		String predictionCollectionName = null;
		predictionCollectionName = getCollectionNameFromParent(fullPath, "ALPHAPULLDOWN_CYCD1_ALL");
		logger.info("outCollectionName: {}", predictionCollectionName);
		return predictionCollectionName;
	}
	
	private Path getPredictionCollectionPath(Path fullPath) {

		Path predictionCollectionName = null;
		predictionCollectionName = getCollectionPathFromParent(fullPath, "ALPHAPULLDOWN_CYCD1_ALL");
		logger.info("prediction collection path: {}", predictionCollectionName);
		return predictionCollectionName;
	}

	public String getPathForMetadata(Path fullPath, String fileName) {
		// Path key is main Prediction level and based e.g.
		// /data/tuvikenej2/ALPHAPULLDOWN_CYCD1_ALL/pulldown_models_CDK6...
		String metadataKeypath;
		if (StringUtils.startsWithIgnoreCase(fileName, "OUTPUT")) {
			metadataKeypath = fullPath.getParent().toString();
			
		}else {
		 metadataKeypath = fullPath.toString();
		}
		// Normalize known roots to /data
		int idx = metadataKeypath.indexOf(File.separator + "tuvikenej2" + File.separator);
		if (idx >= 0) {
			return "/data" + metadataKeypath.substring(idx);
		}
		return metadataKeypath;
	}

	private String getPiCollectionName(String metadataFilePathKey) throws DmeSyncMappingException {
	    String piName = getAttrValueFromMetadataMap(metadataFilePathKey, "data_owner");
	    if (StringUtils.isBlank(piName)) {
	        throw new DmeSyncMappingException("Data Owner field is missing for " + metadataFilePathKey);
	    }
	    String[] parts = piName.trim().split("\\s*,\\s*", 2);
	    if (parts.length != 2 || StringUtils.isBlank(parts[0]) || StringUtils.isBlank(parts[1])) {
	        throw new DmeSyncMappingException("Expected 'Lastname, Firstname' but found: " + piName);
	    }
	    String formatted = parts[1].trim() + "_" + parts[0].trim();
	    logger.info("piCollectionNameFormatted: {}", formatted);
	    return formatted;
	}
	
	private String getBaitProtein(Path originalPath) throws DmeSyncMappingException {
		String name = originalPath.getFileName().toString();
		String marker = "pulldown_models_";
		int markerIndex = name.lastIndexOf(marker);
		if (markerIndex < 0 || StringUtils.isBlank(name.substring(markerIndex + marker.length()))) {
			String message = "Cannot extract bait protein from original file path: " + originalPath;
			logger.error(message);
			throw new DmeSyncMappingException(message);
		}
		return name.substring(markerIndex + marker.length());
	}
	
	PredictionDetails getPredictionDetails(StatusInfo object, Path originalPath, String baitProtein)
			throws DmeSyncMappingException, IOException {
		if (StringUtils.isBlank(object.getDoc()) || StringUtils.isBlank(object.getRunId())) {
			return scanPredictionDetails(originalPath, baitProtein);
		}
		PredictionKey key = new PredictionKey(object.getDoc(), object.getRunId(), originalPath.toAbsolutePath().normalize());
		try {
			return predictionDetailsCache.get(key, () -> scanPredictionDetails(originalPath, baitProtein));
		} catch (ExecutionException e) {
			if (e.getCause() instanceof DmeSyncMappingException) {
				throw (DmeSyncMappingException) e.getCause();
			}
			if (e.getCause() instanceof IOException) {
				throw (IOException) e.getCause();
			}
			throw new IllegalStateException(e.getCause());
		}
	}

	private PredictionDetails scanPredictionDetails(Path originalPath, String baitProtein)
			throws DmeSyncMappingException, IOException {
		Map<String, Long> counts = new TreeMap<>();
		try (Stream<Path> children = Files.list(originalPath)) {
			children.filter(Files::isDirectory)
					.map(path -> path.getFileName().toString())
					.filter(name -> name.startsWith(baitProtein + "_"))
					.map(name -> StringUtils.substringBetween(name, baitProtein + "_", "_and_"))
					.filter(StringUtils::isNotBlank)
					.forEach(accession -> counts.merge(accession, 1L, Long::sum));
		}
		if (counts.size() != 1) {
			String message = "Expected one accession for bait protein " + baitProtein + " under " + originalPath
					+ " but found " + counts.keySet();
			logger.error(message);
			throw new DmeSyncMappingException(message);
		}
		Map.Entry<String, Long> entry = counts.entrySet().iterator().next();
		return new PredictionDetails(entry.getKey(), entry.getValue());
	}
	

}
