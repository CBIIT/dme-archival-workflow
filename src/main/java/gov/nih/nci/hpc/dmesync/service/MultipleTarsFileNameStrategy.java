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
 * File naming strategies for count-based multiple TAR processing. Strategy
 * names are stored in DOC_PREPROCESSING_RULE table and must not change.
 */
public enum MultipleTarsFileNameStrategy {

	/**
	 * Names each TAR as {@code <legacyNameFormat>_part_<n>_of_<total>.tar}. Used by
	 * default when no strategy is configured.
	 */
	LEGACY("legacy"),

	/**
	 * Names each TAR as {@code <prefix>-<firstLabel>-<lastLabel>.tar}, derived from
	 * the first and last folders in the batch. Folder names must follow the format
	 * {@code <prefix>_and_<label>_<accession>}.
	 */
	FOLDER_RANGE("folder-range");

	private static final Logger logger = LoggerFactory.getLogger(MultipleTarsFileNameStrategy.class);

	// Delimiter separating the shared prefix from the label in a folder name.
	private static final String FOLDER_NAME_DELIMITER = "_and_";

	// Identifier of this strategy as stored in the DOC_PREPROCESSING_RULE table
	private final String strategyName;

	MultipleTarsFileNameStrategy(String strategyName) {
		this.strategyName = strategyName;
	}

	/**
	 * Resolves a configured strategy identifier, defaulting to legacy naming when
	 * blank.
	 *
	 * @param strategyName configured identifier, such as {@code folder-range}
	 * @return the matching strategy
	 * @throws DmeSyncWorkflowException if the identifier is not supported
	 */

	public static MultipleTarsFileNameStrategy fromConfig(String strategyName) throws DmeSyncWorkflowException {
		if (StringUtils.isBlank(strategyName)) {
			return LEGACY;
		}
		String normalized = strategyName.trim().toLowerCase(Locale.ROOT);

		// check to see if strategy is in defined list of values

		Optional<MultipleTarsFileNameStrategy> strategy = Arrays.stream(values())
				.filter(candidate -> candidate.strategyName.equals(normalized)).findFirst();
		if (strategy.isEmpty()) {
			String message = "Unsupported multiple TAR filename strategy: " + strategyName;
			logger.error(message);
			throw new DmeSyncWorkflowException(message);
		}
		return strategy.get();
	}

	/**
	 * Creates a TAR filename according to this strategy.
	 *
	 * @param legacyNameFormat base name used by the legacy strategy
	 * @param batch            files or folders assigned to this TAR
	 * @param partNumber       one-based batch number used by the legacy strategy
	 * @param totalParts       total number of batches used by the legacy strategy
	 * @return the generated TAR filename
	 * @throws DmeSyncWorkflowException if the folder-range batch cannot be named
	 */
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
		// Retrieve the first folder name in the batch
		FolderName first = parseFolderName(batch.get(0).getName());

		// Retrieve the last folder name in the batch
		FolderName last = parseFolderName(batch.get(batch.size() - 1).getName());

		// Condition to check all first and last folder start with same prefix
		if (!first.prefix.equals(last.prefix)) {
			String message = "Folder-range TAR batch has different prefixes: " + first.prefix + " and " + last.prefix;
			logger.error("{} First folder: {}, last folder: {}", message, batch.get(0).getName(),
					batch.get(batch.size() - 1).getName());
			throw new DmeSyncWorkflowException(message);
		}
		return first.prefix + "-" + first.label + "-" + last.label + ".tar";
	}

	/**
	 * Selects and orders entries before dividing them into count-based TAR batches.
	 * Folder-range batches contain directories only and are sorted by name so their
	 * contents and first/last-folder TAR names remain consistent across runs.
	 * Legacy batches retain all entries and sort by last-modified time.
	 *
	 * @param files entries found directly under the source folder
	 * @return the selected entries in the order used to assign batch indexes
	 */
	public File[] selectAndSortFiles(File[] files) {
		File[] selectedFiles = this == FOLDER_RANGE
				? Arrays.stream(files).filter(File::isDirectory).toArray(File[]::new)
				: files;
		Comparator<File> comparator = this == FOLDER_RANGE ? Comparator.comparing(File::getName)
				: Comparator.comparing(File::lastModified);
		Arrays.sort(selectedFiles, comparator);
		return selectedFiles;
	}

	/**
	 * Selects regular files that folder-range processing will not archive.
	 *
	 * @param files entries found directly under the source folder for folder-range
	 *              processing
	 * @return regular files excluded from folder-range TAR batches, ordered by name
	 */
	public File[] selectUnarchivedFiles(File[] files) {
		if (this != FOLDER_RANGE) {
			return new File[0];
		}
		File[] unarchivedFiles = Arrays.stream(files).filter(File::isFile).toArray(File[]::new);
		Arrays.sort(unarchivedFiles, Comparator.comparing(File::getName));
		return unarchivedFiles;
	}

	/**
	 * Parses a folder name into its shared prefix and terminal label.
	 *
	 * @param folderName folder name following the folder-range naming convention
	 * @return the parsed prefix and label
	 * @throws DmeSyncWorkflowException if the folder name has an invalid format
	 */
	private static FolderName parseFolderName(String folderName) throws DmeSyncWorkflowException {
		int delimiterIndex = folderName.lastIndexOf(FOLDER_NAME_DELIMITER);
		int accessionIndex = folderName.lastIndexOf("_");
		// Condition to verify the prefix
		if (delimiterIndex <= 0 || accessionIndex <= delimiterIndex + FOLDER_NAME_DELIMITER.length()
				|| accessionIndex + 2 >= folderName.length()) {
			throw invalidFolderName(folderName);
		}
		String prefix = folderName.substring(0, delimiterIndex);

		// Condition to verify there is Interaction protein folder
		String label = folderName.substring(delimiterIndex + FOLDER_NAME_DELIMITER.length(), accessionIndex);
		if (StringUtils.isBlank(prefix) || StringUtils.isBlank(label)) {
			throw invalidFolderName(folderName);
		}
		return new FolderName(prefix, label);
	}

	/**
	 * Logs and creates the workflow exception for a malformed folder name.
	 *
	 * @param folderName folder name that could not be parsed
	 * @return the exception to throw
	 */
	private static DmeSyncWorkflowException invalidFolderName(String folderName) {
		String message = "Folder name does not match the folder-range naming convention: " + folderName;
		logger.error(message);
		return new DmeSyncWorkflowException(message);
	}
	
	/**
	 * Validates that every folder follows the folder-range naming convention and
	 * shares the same prefix.
	 *
	 * @param folders folders selected for folder-range TAR processing
	 * @throws DmeSyncWorkflowException if a folder name is malformed or prefixes differ
	 */
	public void validateFolderNames(List<File> folders) throws DmeSyncWorkflowException {
	  if (this != FOLDER_RANGE || folders == null || folders.isEmpty()) {
	    return;
	  }

	  String expectedPrefix = null;
	  
	  // Condition to verify the sub folders format
	  // It checks that the folder name has the expected structure: a non-empty prefix, the _and_ separator, a non-empty label
	  for (File folder : folders) {
	    FolderName parsed = parseFolderName(folder.getName());

	    if (expectedPrefix == null) {
	      expectedPrefix = parsed.prefix;
	    } else if (!expectedPrefix.equals(parsed.prefix)) {
	      String message = "Sub folders have different prefixes: "
	          + expectedPrefix + " and " + parsed.prefix;
	      logger.error("{} Folder: {}", message, folder.getName());
	      throw new DmeSyncWorkflowException(message);
	    }
	  }
	}

	/**
	 * Holds the parsed parts of a folder name that follows the folder-range naming
	 * convention {@code <prefix>_and_<label>_<accession>}.
	 */
	private static final class FolderName {

		// Text before the last {@code _and_} delimiter, shared by all folders in a
		// batch.
		private final String prefix;

		// Text between the {@code _and_} delimiter and the last underscore
		private final String label;

		private FolderName(String prefix, String label) {
			this.prefix = prefix;
			this.label = label;
		}
	}
}