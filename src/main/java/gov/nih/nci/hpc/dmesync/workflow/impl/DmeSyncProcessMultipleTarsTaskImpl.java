package gov.nih.nci.hpc.dmesync.workflow.impl;

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import javax.annotation.PostConstruct;

import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import gov.nih.nci.hpc.dmesync.domain.DocConfig;
import gov.nih.nci.hpc.dmesync.DmeSyncPathMetadataProcessorFactory;
import gov.nih.nci.hpc.dmesync.domain.StatusInfo;
import gov.nih.nci.hpc.dmesync.dto.DmeSyncMessageDto;
import gov.nih.nci.hpc.dmesync.exception.DmeSyncMappingException;
import gov.nih.nci.hpc.dmesync.exception.DmeSyncStorageException;
import gov.nih.nci.hpc.dmesync.exception.DmeSyncVerificationException;
import gov.nih.nci.hpc.dmesync.exception.DmeSyncWorkflowException;
import gov.nih.nci.hpc.dmesync.jms.DocQueueNameResolver;
import gov.nih.nci.hpc.dmesync.jms.DmeSyncProducer;
import gov.nih.nci.hpc.dmesync.util.TarUtil;
import gov.nih.nci.hpc.dmesync.util.WorkflowConstants;
import gov.nih.nci.hpc.dmesync.workflow.DmeSyncPathMetadataProcessor;
import gov.nih.nci.hpc.dmesync.workflow.DmeSyncTask;
import gov.nih.nci.hpc.dmesync.workflow.MessageService;
import gov.nih.nci.hpc.dmesync.service.MultipleTarsFileNameStrategy;

/**
 * DME Sync Process Multiple Tar Task Implementation
 * 
 * @author konerum3
 */
@Component
public class DmeSyncProcessMultipleTarsTaskImpl extends AbstractDmeSyncTask implements DmeSyncTask {
	
	@Autowired
	private DmeSyncProducer sender;

	@Autowired
	private DocQueueNameResolver queueNameResolver;
	
	@Autowired 
	private DmeSyncPathMetadataProcessorFactory metadataProcessorFactory;
	
	@Autowired 
	private MessageService messageService;
	
	@PostConstruct
	public boolean init() {
		super.setTaskName("ProcessMultipleTarsTask");
		super.setCheckTaskForCompletion(false);
		return true;
	}

	
	public StatusInfo process(StatusInfo object ,  DocConfig config)
			throws DmeSyncVerificationException, DmeSyncWorkflowException, DmeSyncStorageException, DmeSyncMappingException {


		/**
		 * This task is only applicable for some folders in Dataset so below
		 * condition will skip other folders and individual tar file requests when dmesync.process.multiple.tars is true
		 * 
		 */
		DocConfig.SourceConfig sourceConfig = config.getSourceConfig();
		DocConfig.PreprocessingRule preRule = config.getPreprocessingRule();
		DocConfig.UploadConfig upload = config.getUploadConfig();
		
		String sourceDirLeafNode = object.getSourceFilePath() != null
				? ((Paths.get(object.getSourceFilePath())).getFileName()).toString()
				: null;
		DmeSyncPathMetadataProcessor metadataTask = metadataProcessorFactory.getService(config.getDocName());
		
		if (TarUtil.matchesAnyMultipleTarFolder( preRule.multipleTarsDirFolders , sourceDirLeafNode )) {
			  if (metadataTask.isMetadataAvailable(object , config)) { 
			try {

				Path baseDirPath = Paths.get(sourceConfig.sourceBaseDir).toRealPath();
				Path workDirPath = Paths.get(sourceConfig.workBaseDir).toRealPath();
				Path sourceDirPath = Paths.get(object.getOriginalFilePath());
				Path relativePath = baseDirPath.relativize(sourceDirPath);
				String tarWorkDir = workDirPath.toString() + File.separatorChar + relativePath.toString();
				Path tarWorkDirPath = Paths.get(tarWorkDir);
				Files.createDirectories(tarWorkDirPath);
				File directory = new File(object.getOriginalFilePath());
				File[] files = directory.listFiles();

				
				String tarFileParentName = sourceDirPath.getParent().getFileName().toString();
				String tarFileNameFormat = tarFileParentName + "_" + object.getOrginalFileName();
				File tarMappingFile = null;
				
				// Placed the tar contents mapping file outside the tar work directory
 				// to avoid blocking cleanup of the movies/tar subfolder. Used a dataset-
 				// level work directory under syncWorkDir (i.e., syncWorkDir/<dataset>).
 				String tarMappingDir = workDirPath.toString();
 				Path relativeDatasetPath = relativePath.getParent();
 				if (relativeDatasetPath != null) {
 					tarMappingDir = tarMappingDir + File.separatorChar + relativeDatasetPath.toString();
 				}
 				Files.createDirectories(Paths.get(tarMappingDir));
 				tarMappingFile = new File(tarMappingDir,
 							(tarFileNameFormat + "_TarContentsFile.txt"));
				
				BufferedWriter notesWriter ;
                int totalFilesInTars = 0;

				logger.info("[{}] Started multiple tar files processing in {}", super.getTaskName(),
						object.getOriginalFilePath());

				// Check directory permission
				if (!Files.isReadable(Paths.get(object.getOriginalFilePath()))) {
					throw new DmeSyncStorageException("No Read permission to " + object.getOriginalFilePath());
				}

				if (files != null && files.length > 0) {
					// Exclude folders listed in multiple tars excludeFolder property from files array
					if ( StringUtils.isNotBlank(preRule.multipleTarsExcludeFoldersPrefix)) {
						
						 logger.info("{} is excluded for Batch Tar Processing", preRule.multipleTarsExcludeFoldersPrefix);
					    files = TarUtil.excludeBatchFoldersByPrefix(files, preRule.multipleTarsExcludeFoldersPrefix);
					}
					
					

					if (preRule.multipleTarsBatchFolders) {
						    // sort the files based on the last modified date
						    Arrays.sort(files, Comparator.comparing(File::lastModified));
						    notesWriter = new BufferedWriter(new FileWriter(tarMappingFile));
							object = processGroupedFolderTarsRequests(object, files, tarWorkDir, notesWriter , config);
							
					}else {
						// Retrieve the fileNameStrategy from the DOC_PREPROCESSING_RULE table
						MultipleTarsFileNameStrategy fileNameStrategy =
								MultipleTarsFileNameStrategy.fromConfig(preRule.multipleTarsFileNameStrategy);
						
						// Some strategies select only folders and skip the files.  identify the skipped files and list them in the comment column.
						File[] unarchivedFiles = fileNameStrategy.selectUnarchivedFiles(files);
						object.setComments(buildUnarchivedFilesComment(unarchivedFiles));
						
						// Select and sort the files based on the filename stategy.
						files = fileNameStrategy.selectAndSortFiles(files);
						
					List<File> fileList = new ArrayList<>(Arrays.asList(files));
					// Validate the folder names for folder-range folders before creating the batches.
					fileNameStrategy.validateFolderNames(fileList);
					notesWriter = new BufferedWriter(new FileWriter(tarMappingFile));
					int expectedTarRequests = (fileList.size() + preRule.multipleTarsFilesCount - 1) / preRule.multipleTarsFilesCount;
					
				   // setting the expected tars count in DB , In the case of rerun the statusInfo row will already have the getTarContentsCount value.
					int tarsCounter= object.getTarContentsCount()!=null?object.getTarContentsCount():expectedTarRequests;
					object.setTarContentsCount(tarsCounter);
					object = dmeSyncWorkflowService.getService(access).saveStatusInfo(object);
					logger.info("[{}] Updated the expected tars counter value column {} in the DB  ", super.getTaskName(),
							object.getTarContentsCount());
				
					logger.info("[{}] Started creating {} tars with total of  {} for the dataset {} with {} files ", super.getTaskName(),
							tarsCounter,expectedTarRequests, tarFileParentName, fileList.size());

					for (int i = 0; i < expectedTarRequests; i++) {
						int start = i * preRule.multipleTarsFilesCount;
						int end = (Math.min(start + preRule.multipleTarsFilesCount, fileList.size()))-1;
						totalFilesInTars = end+1;
						List<File> subList = fileList.subList(start, end+1);
						
						// Generate the tar FileName based on the strategy
						String tarFileName = fileNameStrategy.createTarFileName(tarFileNameFormat, subList,
								i + 1, expectedTarRequests);

						String tarFilePath = tarWorkDir + File.separatorChar + tarFileName;
						tarFilePath = Paths.get(tarFilePath).normalize().toString();
						int tarContentsCount = end-start + 1;
                      /* Before creating new tar request If verifyPrevUpload is local check these two conditions
                       *   check if already uploaded to dme: if yes check Indexes in the statusInfo row are same: if above condition works write to contents file and skip the tar
                       *   check if there is already record inserted in Db: If yes check the indexes, if not reuse the row from Db record.
                       */
						
						if (upload.verifyPrevUpload) {
							
						  // This  block executes when  dmesync.verify.prev.upload=local
							StatusInfo recordForUploadedTar = dmeSyncWorkflowService.getService(access)
									.findFirstStatusInfoByOriginalFilePathAndSourceFileNameAndStatus(
											object.getOriginalFilePath(), tarFileName, "COMPLETED");
							StatusInfo recordForTarfile = dmeSyncWorkflowService.getService(access)
									.findTopBySourceFileNameAndRunIdAndOriginalFilePath(tarFileName, object.getRunId() , 
											object.getOriginalFilePath());
							
							if (recordForUploadedTar != null) {
								/* if tar already got uploaded to DME(completed status in  statusInfo table,then verify indexes matched
								 *  If indexes matched , then write the contents to tar contents file and continue
								 *  If indexed doesn't matched, then insert row with error message in the database. 
								 **/
								
								if (start != recordForUploadedTar.getTarIndexStart()
										|| end != recordForUploadedTar.getTarIndexEnd()) {
								// If tar start index and tar end index doesn't match with indexes of uploaded file, insert a new row in status info table with error 
									String errorMsg = "Tar range indexes doesn't matched with expected index ranges tar start Index:"
											+ start + "UploadedStartIndex:" + recordForUploadedTar.getTarIndexStart()
											+ "tar end index:" + end + " uploadedEndIndex:"
											+ recordForUploadedTar.getTarIndexEnd();
									logger.info("[{}] UploadedTarIndexes {} mismatch Inserting error row in database {}", super.getTaskName(),
											tarFileName, errorMsg);
									StatusInfo indexErrorRow = insertErrorRowforTar(object, tarFileName, start, end,
											errorMsg);
									
									
								} else {
									//If tar start index matches and tar is already uploaded , then log the info.
									logger.info(
											"[{}] Skipping the Creation of tar request {} since this is already got uploaded  {} {}",
											super.getTaskName(), tarFileName, recordForUploadedTar.getId(),
											recordForUploadedTar.getStatus());
									List<StatusInfo> duplicateRows = dmeSyncWorkflowService.getService(access)
											.findByOriginalFilePathAndSourceFileNameAndStatus(object.getOriginalFilePath(),
													tarFileName , WorkflowConstants.FAILED);
									if (!duplicateRows.isEmpty()) {
										List<Long> objectIds = duplicateRows.stream().map(StatusInfo::getId)
												.collect(Collectors.toList());
										dmeSyncWorkflowService.getService(access).deleteStatusInfoByIds(objectIds);
										logger.info(
												"[{}] Deleting the duplicate row for {} with ID {} because there is already uploaded row {} with {} status",
												super.getTaskName(), tarFileName,objectIds, recordForUploadedTar.getId(),
												recordForUploadedTar.getStatus());
									}

								}
								writeToContentsFile(notesWriter, tarFileName, subList);
								continue;
								
							} else if (recordForTarfile != null) {
								// If there is already record in DB for this tar mainly for failed tar reruns, reuse the existing tar for the tar request 
								
									if (start != recordForTarfile.getTarIndexStart()
											|| end != recordForTarfile.getTarIndexEnd()) {
										
										// If tar start index and tar end index doesn't match with indexes of uploaded file, insert a new row in status info table with error 
										String errorMsg = "TarRange Indexes doesn't matched with expected Index ranges tarStartIndex:"
												+ start + "UploadedStartIndex:" + recordForTarfile.getTarIndexStart()
												+ "tarEndIndex:" + end + " uploadedEndIndex:"
												+ recordForTarfile.getTarIndexEnd();

										logger.info("[{}] UploadedTarIndexes {} mismatch {}", super.getTaskName(),
												tarFileName, errorMsg);
										StatusInfo indexErrorRow = insertErrorRowforTar(object, tarFileName, start, end,
												errorMsg);
										
									} else {
										//If tar start index matches and existing tar record is available in database , then send the existing Id to database
										logger.info("[{}]Enqueuing the existing tar request {} with Id{} from DB {}",
												super.getTaskName(), tarFileName ,recordForTarfile.getId(), tarFilePath);
										enqueueRequestToJms(recordForTarfile, config);
									}
									
							}else {
								
								// If tar is not uploaded or existing record is not in database, mainly for new tar request
								// add new row in status info table for tar, send the new row Id to JMS queue
								
								StatusInfo newTarRequest = insertNewRowforTar(object, tarFileName, true, start, end, null , tarContentsCount);
								// Send the objectId to the message queue for processing
								logger.info("[{}]Enqueuing the new tar request {} with Id {}", super.getTaskName(),
										tarFileName,newTarRequest.getId());
								enqueueRequestToJms(newTarRequest, config);
							}
							
						} else {
							// If s value is none. This means doesn't check the database for uploads then add new row in status info table for tar, send the new row Id to JMS queue
							StatusInfo newTarRequest = insertNewRowforTar(object, tarFileName, true, start, end, null , tarContentsCount);
							logger.info("[{}]Enqueuing the new tar request {}", super.getTaskName(),
									newTarRequest.getId());
							enqueueRequestToJms(newTarRequest, config);
						}

						writeToContentsFile(notesWriter, tarFileName, subList);
					}

					notesWriter.close();
					logger.info("[{}] Ended Multiple tar requests processing in {}", super.getTaskName());
					
					
					logger.info("[{}] Started Multiple tar requests Verification  in {}", super.getTaskName());
					List<StatusInfo> totalRequestsForFolder;
					if (upload.verifyPrevUpload) {
						// If local, get the query based on original file Path movies
						totalRequestsForFolder = dmeSyncWorkflowService.getService(access)
								.findAllByDocAndLikeOriginalFilePath(config.getDocName(), object.getOriginalFilePath());
					} else {
						// If local, get the query based on run_id
						totalRequestsForFolder = dmeSyncWorkflowService.getService(access)
								.findAllByDocAndRunIdAndLikeOriginalFilePath(config.getDocName(), object.getRunId(),
										object.getOriginalFilePath());
					}

					long totalTarsRequests = totalRequestsForFolder.stream().filter(t -> t.getTarIndexStart() != null)
							.count();
					;
					
					// verify if all the files in folder got added to files in tar requests. If not throw the exception
					if (totalFilesInTars != files.length) {
						object.setError((" Files in original folder " + files.length
								+ " doesn't match the files in multiple tars requests " + totalFilesInTars));
						dmeSyncWorkflowService.getService(access).recordError(object , true);
						throw new DmeSyncVerificationException((" Files in original folder " + files.length
								+ " doesn't match the files in multiple created tars " + totalFilesInTars));
					} 
					if (expectedTarRequests != (totalTarsRequests)) {  
						// verify if all the tar requests are inserted in status_info table.If not throw the exception
						object.setError((" Expected tar creation Requests " + expectedTarRequests
								+ " doesn't match the creation requests in DB " + totalTarsRequests));
						dmeSyncWorkflowService.getService(access).recordError(object , true);
						throw new DmeSyncWorkflowException((" Expected tar creation Requests " + expectedTarRequests
								+ " doesn't match the creation requests in DB " + totalTarsRequests));
						
						
					} 
						// If all the verifications are true, This block gets executed.
						logger.info("[{}] Completed Multiple tar requests Verification Completed in {}",
								super.getTaskName());
					}

						StatusInfo checkForUploadedContentsFile = dmeSyncWorkflowService.getService(access)
								.findTopStatusInfoByDocAndSourceFilePathAndOriginalFilePath(config.getDocName(),
										tarMappingFile.getAbsolutePath() , object.getOriginalFilePath());

						
						
						if (upload.verifyPrevUpload && checkForUploadedContentsFile!=null) {
							
						   if( StringUtils.equalsIgnoreCase("COMPLETED", checkForUploadedContentsFile.getStatus())) {
							   // Tar contents file request have already uplaoded in previous run
							   logger.info(
										"[{}] Tar Contents file already uploaded to DME  {} ,{} ,{}",
										super.getTaskName(), checkForUploadedContentsFile.getSourceFileName(), checkForUploadedContentsFile.getId(),
										checkForUploadedContentsFile.getStatus());
							   
						   } else if (object.getTarContentsCount()==0) {
								// tarContentsCounter : number of tars remaining to be uploaded .
							  // If the contents file is not uploaded and all the tars are uploaded, so enqueing the contents file 
							logger.info("[{}]Enqueuing the existing contents file upload request {}", super.getTaskName(),
										tarMappingFile.getName());
							checkForUploadedContentsFile.setStatus(null);
							checkForUploadedContentsFile.setError("");
							checkForUploadedContentsFile.setRetryCount(0L);
							checkForUploadedContentsFile.setEndWorkflow(false);
							checkForUploadedContentsFile.setFilesize(tarMappingFile.length());
							checkForUploadedContentsFile = dmeSyncWorkflowService.getService(access).saveStatusInfo(checkForUploadedContentsFile);
							enqueueRequestToJms(checkForUploadedContentsFile, config);
						   }
						} else {
							// If there is no content files record in DB, create a new one.
							logger.info("[{}]Inserting the new contents file upload request {}", super.getTaskName(),
									tarMappingFile.getName());
							// add new row in status info table for uploading tarContentsFile.
							StatusInfo contentsFileRecord = insertNewRowforTar(object, tarMappingFile.getName(), false, null,
									null, tarMappingFile , 0);
							if (object.getTarContentsCount()==0) {
								// tarContentsCounter : number of tars remaining to be uploaded .
								  // If the contents file is not uploaded and all the tars are uploaded, so enqueing the contents file 
								logger.info("[{}]Enqueuing the contents file upload request {}", super.getTaskName(),
											tarMappingFile.getName());
								enqueueRequestToJms(contentsFileRecord, config);
							}
							// This contentsFileRecord objectId is send to the message queue in the cleanup task after all tars are uploaded
						 }
						
					    object = dmeSyncWorkflowService.getService(access).findStatusInfoById(object.getId()).orElseThrow();
						logger.info("[{}] Tars counter value column {} in the DB  ", super.getTaskName(),
								object.getTarContentsCount());
						
						// update the current status info row as completed so this workflow is completed and next task won't be processed.
						object.setStatus(WorkflowConstants.COMPLETED);
						object.setRunId(WorkflowConstants.toIgnoredRunId(object.getRunId()));
						object.setEndWorkflow(true);
						object.setSourceFilePath(object.getOriginalFilePath());
						object = dmeSyncWorkflowService.getService(access).saveStatusInfo(object);
						
						logger.info("[{}] Multiple Tar folder row status changed to {} in the DB for path {} ", super.getTaskName(),
								object.getStatus(),object.getOriginalFilePath() );
					
				}
			} catch (Exception e) {
				logger.error("[{}] error {}", super.getTaskName(), e.getMessage(), e);
				throw new DmeSyncStorageException("Error occurred during batch tarring. " + e.getMessage(), e);
			}
		} 
	else {
		logger.info("No need to upload folder : {}", object.getOriginalFilePath());
		object.setStatus(WorkflowConstants.FAILED);
		object.setRunId(WorkflowConstants.toIgnoredRunId(object.getRunId()));
		object.setEndWorkflow(true);
		object.setError("No need to upload yet");
		object = dmeSyncWorkflowService.getService(access).saveStatusInfo(object);
	   } 
	}
		return object;

	}

	private StatusInfo insertNewRowforTar(StatusInfo object, String sourceFileName, boolean isTarRequest,
			Integer tarStartIndex, Integer tarEndIndex, File sourceFile, int tarContentsCount ) throws IOException {

		StatusInfo statusInfo = new StatusInfo();
		statusInfo.setRunId(object.getRunId());
		statusInfo.setOrginalFileName(object.getOrginalFileName());
		statusInfo.setOriginalFilePath(object.getOriginalFilePath());
		statusInfo.setSourceFileName(sourceFileName);
		statusInfo.setStartTimestamp(new Date());
		statusInfo.setDoc(object.getDoc());
		if (isTarRequest) {
			statusInfo.setTarIndexEnd(tarEndIndex);
			statusInfo.setTarIndexStart(tarStartIndex);
			statusInfo.setFilesize(0L);
		} else {
			statusInfo.setSourceFilePath(sourceFile.getAbsolutePath());
			statusInfo.setFilesize(sourceFile.length());
			// Set the status to pending for the contents file upload request. This will be changed to completed after the contents file is uploaded to DME.
			statusInfo.setStatus(WorkflowConstants.PENDING);
			statusInfo.setError(messageService.get("CONTENTS_FILE_PENDING_MSG"));
		}
		
		statusInfo.setTarContentsCount(tarContentsCount);
		statusInfo = dmeSyncWorkflowService.getService(access).saveStatusInfo(statusInfo);

		return statusInfo;

	}

	private StatusInfo insertErrorRowforTar(StatusInfo object, String sourceFileName, Integer tarStartIndex,
			Integer tarEndIndex, String error) throws IOException {

		StatusInfo statusInfo = new StatusInfo();
		statusInfo.setRunId(object.getRunId());
		statusInfo.setOrginalFileName(object.getOrginalFileName());
		statusInfo.setOriginalFilePath(object.getOriginalFilePath());
		statusInfo.setSourceFileName(sourceFileName);
		statusInfo.setStartTimestamp(new Date());
		statusInfo.setDoc(object.getDoc());
		statusInfo.setTarIndexEnd(tarEndIndex);
		statusInfo.setTarIndexStart(tarStartIndex);
		statusInfo.setSourceFilePath(object.getOriginalFilePath());
		statusInfo.setFilesize(0L);
		statusInfo.setStatus(WorkflowConstants.RunStatus.FAILED.toString());
		statusInfo.setError(error);
		statusInfo.setStatus(WorkflowConstants.FAILED);

		statusInfo = dmeSyncWorkflowService.getService(access).saveStatusInfo(statusInfo);

		return statusInfo;

	}

	private void writeToContentsFile(BufferedWriter notesWriter, String tarFileName, List<File> subList)
			throws IOException {

		notesWriter.write("Tar File: " + tarFileName + "\n");
		for (File fileName : subList) {
			notesWriter.write(tarFileName + " " + fileName.getName() + "\n");
		}
		notesWriter.write("\n");
	}
	
	private void enqueueRequestToJms(StatusInfo object, DocConfig config) {
		DmeSyncMessageDto message = new DmeSyncMessageDto();
		message.setObjectId(object.getId());
		message.setDocConfigId(config.getId());
		sender.send(message, queueNameResolver.resolve(config));
		logger.info("get queue count" + sender.getQueueCount(queueNameResolver.resolve(config)));
		
	}
	
	
	private StatusInfo processGroupedFolderTarsRequests(StatusInfo object, File[] files, String tarWorkDir,

			BufferedWriter notesWriter, DocConfig config) throws IOException, DmeSyncVerificationException {
		
		DocConfig.PreprocessingRule preRule = config.getPreprocessingRule();
		DocConfig.UploadConfig upload = config.getUploadConfig();
		logger.info("[{}] Grouping enabled: delimiter='{}', level={}", super.getTaskName(), preRule.multipleTarsBatchFolderDelimiter,
				preRule.multipleTarsBatchFolderLevel);

			

		// Only directories (site folders)
		List<File> siteFolders = Arrays.stream(files).filter(File::isDirectory)
				.sorted(Comparator.comparing(File::getName)).collect(Collectors.toList());

		// groupKey ("1_11") -> folders in that group
		Map<String, List<File>> grouped = new LinkedHashMap<>();
		List<File> nonMatching = new ArrayList<>();

		for (File f : siteFolders) {
			Optional<String> keyOpt = TarUtil.buildBatchGroupKey(f.getName(), preRule.multipleTarsBatchFolderDelimiter,
					preRule.multipleTarsBatchFolderLevel);
			if (keyOpt.isEmpty()) {
				nonMatching.add(f);
				continue;
			}
			grouped.computeIfAbsent(keyOpt.get(), k -> new ArrayList<>()).add(f);
		}

		if (!nonMatching.isEmpty()) {
			logger.error(
					"[{}] {} folder(s) under {} did not match the expected batch folder naming convention (delimiter='{}', level={}). Sample={}",
					super.getTaskName(), nonMatching.size(), object.getOriginalFilePath(), preRule.multipleTarsBatchFolderDelimiter,
					preRule.multipleTarsBatchFolderLevel,
					nonMatching.stream().limit(10).map(File::getName).collect(Collectors.toList()));
			throw new DmeSyncVerificationException("folder(s) under " + object.getOriginalFilePath()
					+ " did not match the expected batch folder naming convention (delimiter='" + preRule.multipleTarsBatchFolderDelimiter
					+ "', level=" + preRule.multipleTarsBatchFolderLevel + ")");

		}

		int expectedTarRequests = grouped.size();

		// expected tars count in DB
		int tarsCounter = object.getTarContentsCount() != null ? object.getTarContentsCount() : expectedTarRequests;
		object.setTarContentsCount(tarsCounter);
		object = dmeSyncWorkflowService.getService(access).saveStatusInfo(object);

		logger.info("[{}] Grouped folder batching enabled. Creating {} tar requests from {} batch folders in {}",
				super.getTaskName(), expectedTarRequests, siteFolders.size(), object.getOriginalFilePath());

		// using a folder coverage check to check if all folders in the base folder are covered.
		int coveredFolders = 0;

		
		for (Map.Entry<String, List<File>> entry : grouped.entrySet()) {
			String groupKey = entry.getKey(); // e.g. "1_11"
			List<File> foldersInGroup = entry.getValue();

			coveredFolders += foldersInGroup.size();

			// tar name as groupKey.tar which is used tarTask to select folders to tar for this request
			String tarFileName = groupKey + ".tar";
			String tarFilePath = tarWorkDir + File.separatorChar + tarFileName;
			tarFilePath = Paths.get(tarFilePath).normalize().toString();

			int tarContentsCount = foldersInGroup.size();
			
			if (upload.verifyPrevUpload) {

				StatusInfo recordForUploadedTar = dmeSyncWorkflowService.getService(access)
						.findFirstStatusInfoByOriginalFilePathAndSourceFileNameAndStatus(object.getOriginalFilePath(),
								tarFileName, "COMPLETED");

				StatusInfo recordForTarfile = dmeSyncWorkflowService.getService(access)
						.findTopBySourceFileNameAndRunIdAndOriginalFilePath(tarFileName, object.getRunId(), object.getOriginalFilePath());

				if (recordForUploadedTar != null) {
					logger.info("[{}] Skipping grouped tar {} since already uploaded (id={}, status={})",
							super.getTaskName(), tarFileName, recordForUploadedTar.getId(),
							recordForUploadedTar.getStatus());
					// Mapping file
					writeToContentsFile(notesWriter, tarFileName, foldersInGroup);
					continue;

				} else if (recordForTarfile != null) {
					// reuse existing row
					logger.info("[{}] Enqueuing existing grouped tar request {} id={} path={}", super.getTaskName(),
							tarFileName, recordForTarfile.getId(), tarFilePath);
					enqueueRequestToJms(recordForTarfile, config);

				} else {
					// create new row
					StatusInfo newTarRequest = insertNewRowforTar(object, tarFileName, true, 0, 0, null,
							tarContentsCount);
					newTarRequest.setTarContentsCount(foldersInGroup.size());
					logger.info("[{}] Enqueuing new grouped tar request {} id={}", super.getTaskName(), tarFileName,
							newTarRequest.getId());
					enqueueRequestToJms(newTarRequest, config);
				}

			} else {
				StatusInfo newTarRequest = insertNewRowforTar(object, tarFileName, true, 0, 0, null,
						tarContentsCount);
				logger.info("[{}] Enqueuing new grouped tar request {} id={}", super.getTaskName(), tarFileName,
						newTarRequest.getId());
				enqueueRequestToJms(newTarRequest, config);
			}

			//  mapping file: write tar -> folder names
			writeToContentsFile(notesWriter, tarFileName, foldersInGroup);

		}

		notesWriter.close();

		// Folder coverage verification
		int expectedCovered = siteFolders.size();
		if (coveredFolders != expectedCovered) {
			object.setError("Grouped site folder coverage mismatch: covered=" + coveredFolders + " expected="
					+ expectedCovered);
			dmeSyncWorkflowService.getService(access).recordError(object , true);
			throw new DmeSyncVerificationException(object.getError());
		}

		return object;
	}
    
	
	private String buildUnarchivedFilesComment(File[] files) {
		if (files.length == 0) {
			return null;
		}
		String fileList = Arrays.stream(files)
				.map(File::getName)
				.sorted()
				.collect(Collectors.joining(","));
		return "The following files in this prediction folder were not archived because "
				+ "files in the folder are excluded:\n" + fileList;
	}
	

	

}
