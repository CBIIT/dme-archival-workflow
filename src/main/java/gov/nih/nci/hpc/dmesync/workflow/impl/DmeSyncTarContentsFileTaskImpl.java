package gov.nih.nci.hpc.dmesync.workflow.impl;

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.FileWriter;
import java.io.IOException;
import java.nio.file.FileVisitOption;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Date;
import java.util.List;

import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import javax.annotation.PostConstruct;

import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.apache.commons.io.FilenameUtils;
import gov.nih.nci.hpc.dmesync.util.ExcelUtil;
import gov.nih.nci.hpc.dmesync.util.TarContentsFileUtil;
import gov.nih.nci.hpc.dmesync.domain.DocConfig;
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
import gov.nih.nci.hpc.dmesync.workflow.DmeSyncTask;
import gov.nih.nci.hpc.dmesync.util.TarTaskContext;
/**
 * DME Sync Tar Contents File Task Implementation
 * 
 * @author konerum3
 */
@Component
public class DmeSyncTarContentsFileTaskImpl extends AbstractDmeSyncTask implements DmeSyncTask {

	@Value("${dmesync.max.recommended.file.size}")
	private String maxRecommendedFileSize;

	@PostConstruct
	public boolean init() {
		super.setTaskName("TarContentsFileTask");
	    super.setCheckTaskForCompletion(false);
		return true;
	}


	@Autowired
	private DmeSyncProducer sender;

	@Autowired
	private DocQueueNameResolver queueNameResolver;

	@Override
	public StatusInfo process(StatusInfo object, DocConfig config)
			throws DmeSyncMappingException, DmeSyncWorkflowException, DmeSyncStorageException {
				
	  DocConfig.SourceConfig sourceConfig = config.getSourceConfig();
	  DocConfig.PreprocessingRule preRule = config.getPreprocessingRule();
	
	  // This Task is only for creating the tar contents file for the original files which are not tar files but only workflow creates the tar when selective scan is enabled.
		if (!(config.getSourceRule().selectiveScan
 				&& TarUtil.isSelectiveScanFileUpload(Paths.get(object.getOriginalFilePath())))
				&& (object.getSourceFileName() != null && object.getSourceFileName().endsWith("tar"))) {

    	  try {
			// Construct work dir path
			Path baseDirPath = Paths.get(sourceConfig.sourceBaseDir).toRealPath();
			Path workDirPath = Paths.get(sourceConfig.workBaseDir).toRealPath();
			Path sourceDirPath = Paths.get(object.getOriginalFilePath());
			Path relativePath = baseDirPath.relativize(sourceDirPath);
			String tarWorkDir = workDirPath.toString() + File.separatorChar + relativePath.toString();
			Path tarWorkDirPath = Paths.get(tarWorkDir);
			String 	tarFileName = object.getOrginalFileName() + ".tar";

					File tarMappingFile = new File(tarWorkDir + "/" + tarFileName +WorkflowConstants.tarContentsFileEndswith);
					logger.info("[{}] Creating Tar contents file {}", super.getTaskName(),
							tarMappingFile.getAbsolutePath());
					File tarExcludedFile =null;
					if(preRule.tarExcludedContentsFile) {
						 tarExcludedFile = new File(tarWorkDir + "/" + tarFileName +WorkflowConstants.tarExcludedContentsFileEndswith);
						logger.info("[{}] Creating Tar excluded contents file {}", super.getTaskName(),
								tarExcludedFile.getAbsolutePath());
					}

					createContentsFile(tarMappingFile,sourceDirPath,object,tarExcludedFile, config);
				} catch (Exception e) {
			logger.error("[{}] error {}", super.getTaskName(), e.getMessage(), e);
			throw new DmeSyncStorageException("Error occurred during tar. " + e.getMessage(), e);
		} 
      }
		return object;
	}

	
	
	// This method validate and sends content file request to JMS if contents file is not uploaded to DME
	private void sendContentsFileRequestToJms(File tarMappingFile, StatusInfo object, DocConfig config) throws IOException {

		DocConfig.UploadConfig upload = config.getUploadConfig();
		
		StatusInfo checkForUploadedContentsFile = dmeSyncWorkflowService.getService(access)
				.findTopStatusInfoByDocAndSourceFilePathAndOriginalFilePath(config.getDocName(), tarMappingFile.getAbsolutePath() , object.getOriginalFilePath());

		StatusInfo contentsFileRecord = null;

		if ("local".equals(upload.verifyPrevUpload) && checkForUploadedContentsFile != null) {

			if (StringUtils.equalsIgnoreCase("COMPLETED", checkForUploadedContentsFile.getStatus())) {
				// Tar contents file request have already uplaoded in previous run
				logger.info("[{}] Tar Contents file already uploaded to DME  {} ,{} ,{}", super.getTaskName(),
						checkForUploadedContentsFile.getSourceFileName(), checkForUploadedContentsFile.getId(),
						checkForUploadedContentsFile.getStatus());
			} else {
				checkForUploadedContentsFile.setRunId(object.getRunId());
				checkForUploadedContentsFile.setStatus(null);
				checkForUploadedContentsFile.setError("");
				checkForUploadedContentsFile.setRetryCount(0L);
				checkForUploadedContentsFile.setEndWorkflow(false);
				checkForUploadedContentsFile.setFilesize(tarMappingFile.length());
				checkForUploadedContentsFile = dmeSyncWorkflowService.getService(access).saveStatusInfo(checkForUploadedContentsFile);
				contentsFileRecord = checkForUploadedContentsFile;
			}
		} else {
			// If there is no content files record in DB, create a new one.
			logger.info("[{}]Inserting the new contents file upload request {}", super.getTaskName(),
					tarMappingFile.getName());
			// add new row in status info table for uploading tarContentsFile.
			contentsFileRecord = insertNewRowForContentsFile(tarMappingFile, object);
		}

		if (contentsFileRecord != null) {

			upsertTaskByTaskName(contentsFileRecord.getId(), "TarTask");
			// This contentsFileRecord objectId is send to the message queue in the cleanup
			DmeSyncMessageDto message = new DmeSyncMessageDto();
			message.setObjectId(contentsFileRecord.getId());
			message.setDocConfigId(config.getId());
			sender.send(message, queueNameResolver.resolve(config));
			logger.info("get queue count" + sender.getQueueCount(queueNameResolver.resolve(config)));
		}

	}
	
	private void createContentsFile(File tarMappingFile, Path sourceDirPath, StatusInfo object , File tarExcludedFile, DocConfig config)
			throws IOException, DmeSyncMappingException {

		DocConfig.PreprocessingRule preRule = config.getPreprocessingRule();
		
		BufferedWriter tarContentsFileWriter = new BufferedWriter(new FileWriter(tarMappingFile));

		
		// Use the file lists already collected by TarTask when available, so the
		// source directory does not have to be walked a second time.
		List<File> includedTarFiles = TarTaskContext.getIncludedFiles();
		List<File> excludedTarFiles = TarTaskContext.getExcludedFiles();
		if (includedTarFiles == null) {
			// Fallback: TarTask context is not available (e.g. standalone run). Walk the
			// source directory as before
			logger.info("Included files list is blank in ThreadLocal context, rebuilding from source directory");
			File[] files = sourceDirPath.toFile().listFiles();
		  if (files != null && files.length > 0) {
			Arrays.sort(files, Comparator.comparing(File::lastModified));
			// List<File> fileList = new ArrayList<>(Arrays.asList(files));

			// Using Files.walkFileTree() to traverse the directory and subdirectories
			 includedTarFiles = new ArrayList<>();
		     excludedTarFiles = new ArrayList<>();
		     final List<File> includedRef = includedTarFiles;
			 final List<File> excludedRef = excludedTarFiles;
		     Files.walkFileTree(sourceDirPath, new SimpleFileVisitor<Path>() {
		            @Override
		            public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
		            	// Don't visit this directory or its files    
		                if(preRule.tarExcludeFolder != null && !preRule.tarExcludeFolder.isEmpty() && preRule.tarExcludeFolder.contains(dir.getFileName().toString())) {
                  	      logger.info("{} is excluded for tar", dir.getFileName().toString());
                  	     // excludedTarFiles.add(dir.toFile());
                  	    return FileVisitResult.SKIP_SUBTREE; 
		                }                     	
		                return FileVisitResult.CONTINUE;
		            }

		            @Override
		            public FileVisitResult visitFile(Path path, BasicFileAttributes attrs) {
		            	try {
	                        if (Files.isSymbolicLink(path)) {
	                            try {
	                                Path target = Files.readSymbolicLink(path);
	                                Path resolved = path.getParent().resolve(target).normalize();
	                                

	                                if (Files.exists(resolved) && Files.isReadable(resolved)) {
	                                	includedRef.add(path.toFile());  // Valid symlink
	                                } else {
	                                    logger.error("{} is not supported", path.toString());
	                                    excludedRef.add(path.toFile());  // Broken or unreadable symlink
	                                }
	                            } catch (IOException e) {
                                    logger.error("{} is not supported", path.toString());
                                    excludedRef.add(path.toFile()); // Couldn't resolve symlink
	                            }
	                        } else if (Files.isReadable(path)) {
	                        	includedRef.add(path.toFile()); // Regular readable file
	                        } else {
                                logger.error("{} is not readable", path.toString());
                                excludedRef.add(path.toFile()); // Not readable
	                        }

	                    } catch (Exception e) {
	                    	excludedRef.add(path.toFile()); // Any error accessing file
	                    }
		                return FileVisitResult.CONTINUE;
		            }
		        });
		  }
		}
		try {
		    if(!includedTarFiles.isEmpty()) {
			boolean contentsFileCheck = TarContentsFileUtil.writeToTarContentsFile(tarContentsFileWriter,
					object.getOriginalFilePath(), true , includedTarFiles);
			if (contentsFileCheck) {
				sendContentsFileRequestToJms(tarMappingFile, object, config);
			}
		    }
			if(tarExcludedFile!=null && !excludedTarFiles.isEmpty()) {
				BufferedWriter excludedFilesContentsFileWriter = new BufferedWriter(new FileWriter(tarExcludedFile));
				boolean excludedContentsFileCheck = TarContentsFileUtil.writeToTarContentsFile(excludedFilesContentsFileWriter,
						object.getOriginalFilePath(), false , excludedTarFiles);

				if (excludedContentsFileCheck) {
					sendContentsFileRequestToJms(tarExcludedFile, object, config);
				}
			}
		} finally {
			try {
 				tarContentsFileWriter.close();
 			} finally {
 				TarTaskContext.clear();
 			}
		}
	}
	

	private StatusInfo insertNewRowForContentsFile(File tarMappingFile, StatusInfo object) {
		StatusInfo statusInfo = new StatusInfo();
		statusInfo.setRunId(object.getRunId());
		statusInfo.setOrginalFileName(object.getOrginalFileName());
		statusInfo.setOriginalFilePath(object.getOriginalFilePath());
		statusInfo.setSourceFileName(tarMappingFile.getName());
		statusInfo.setStartTimestamp(new Date());
		statusInfo.setDoc(object.getDoc());
		statusInfo.setSourceFilePath(tarMappingFile.getAbsolutePath());
		statusInfo.setFilesize(tarMappingFile.length());

		statusInfo = dmeSyncWorkflowService.getService(access).saveStatusInfo(statusInfo);

		return statusInfo;

	}


}
