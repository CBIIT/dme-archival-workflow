package gov.nih.nci.hpc.dmesync.service;

import java.io.File;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import gov.nih.nci.hpc.dmesync.exception.DmeSyncWorkflowException;
/**
 * File naming strategies for count-based multiple TAR processing.
 * Strategy names are stored in DOC_PREPROCESSING_RULE and must not change.
 */
public enum MultipleTarsFileNameStrategy {
  LEGACY("legacy"),
  FOLDER_RANGE("folder-range");
  private static final Logger logger = LoggerFactory.getLogger(MultipleTarsFileNameStrategy.class);
  private static final String FOLDER_NAME_DELIMITER = "_and_";
  private final String strategyName;
  MultipleTarsFileNameStrategy(String strategyName) {
    this.strategyName = strategyName;
  }
  public static MultipleTarsFileNameStrategy fromConfig(String strategyName)
      throws DmeSyncWorkflowException {
    if (StringUtils.isBlank(strategyName)) {
      return LEGACY;
    }
    String normalized = strategyName.trim().toLowerCase(Locale.ROOT);
    Optional<MultipleTarsFileNameStrategy> strategy = Arrays.stream(values())
        .filter(candidate -> candidate.strategyName.equals(normalized))
        .findFirst();
    if (strategy.isEmpty()) {
      String message = "Unsupported multiple TAR filename strategy: " + strategyName;
      logger.error(message);
      throw new DmeSyncWorkflowException(message);
    }
    return strategy.get();
  }
  public String createTarFileName(String legacyNameFormat, List<File> batch, int partNumber, int totalParts)
      throws DmeSyncWorkflowException {
    if (this == LEGACY) {
      return legacyNameFormat + "_part_" + partNumber + "_of_" + totalParts + ".tar";
    }
    if (batch == null || batch.isEmpty()) {
      String message = "Cannot create a folder-range TAR name for an empty batch";
      logger.error(message);
      throw new DmeSyncWorkflowException(message);
    }
    FolderName first = parseFolderName(batch.get(0).getName());
    FolderName last = parseFolderName(batch.get(batch.size() - 1).getName());
    if (!first.prefix.equals(last.prefix)) {
      String message = "Folder-range TAR batch has different prefixes: " + first.prefix + " and " + last.prefix;
      logger.error("{} First folder: {}, last folder: {}", message, batch.get(0).getName(),
          batch.get(batch.size() - 1).getName());
      throw new DmeSyncWorkflowException(message);
    }
    return first.prefix + "-" + first.label + "-" + last.label + ".tar";
  }
  public void sortFiles(File[] files) {
    Comparator<File> comparator = this == FOLDER_RANGE
        ? Comparator.comparing(File::getName)
        : Comparator.comparing(File::lastModified);
    Arrays.sort(files, comparator);
  }
  private static FolderName parseFolderName(String folderName) throws DmeSyncWorkflowException {
    int delimiterIndex = folderName.lastIndexOf(FOLDER_NAME_DELIMITER);
    int accessionIndex = folderName.lastIndexOf("_");
    if (delimiterIndex <= 0 || accessionIndex <= delimiterIndex + FOLDER_NAME_DELIMITER.length()
        || accessionIndex + 2 >= folderName.length()) {
      throw invalidFolderName(folderName);
    }
    String prefix = folderName.substring(0, delimiterIndex);
    String label = folderName.substring(delimiterIndex + FOLDER_NAME_DELIMITER.length(), accessionIndex);
    if (StringUtils.isBlank(prefix) || StringUtils.isBlank(label)) {
      throw invalidFolderName(folderName);
    }
    return new FolderName(prefix, label);
  }
  private static DmeSyncWorkflowException invalidFolderName(String folderName) {
    String message = "Folder name does not match the folder-range naming convention: " + folderName;
    logger.error(message);
    return new DmeSyncWorkflowException(message);
  }
  private static final class FolderName {
    private final String prefix;
    private final String label;
    private FolderName(String prefix, String label) {
      this.prefix = prefix;
      this.label = label;
    }
  }
}