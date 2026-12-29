package gov.nih.nci.hpc.dmesync.util;

import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveInputStream;
import org.apache.commons.compress.archivers.tar.TarArchiveOutputStream;
import org.apache.commons.compress.archivers.tar.TarConstants;
import org.apache.commons.compress.archivers.tar.TarFile;
import org.apache.commons.compress.compressors.gzip.GzipCompressorInputStream;
import org.apache.commons.compress.compressors.gzip.GzipCompressorOutputStream;
import org.apache.commons.compress.utils.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileSystems;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.nio.file.Paths;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Optional;
import java.util.regex.Pattern;

public class TarUtil {

  static final Logger logger = LoggerFactory.getLogger(TarUtil.class);

  private TarUtil() {}

  /**
   * Create a tar archive, optionally retaining empty directories.
   *
   * @param name the name of the tar file
   * @param sourceDirPath the path to the folder to be tarred.
   * @param excludeFolders list of folder names to exclude from tar
   * @param excludeFileMatchers list of patterns to exclude from the tar
   * @param ignoreBrokenLinksInTar whether broken links should be ignored
   * @param includeEmptyDirectories whether empty directories should be written as TAR entries
   * @param files the files to tar
   * @throws Exception if archive creation fails
   */
  public static void tar(String name, Path sourceDirPath, List<String> excludeFolders, List<String> excludeFilePatterns,
		  boolean ignoreBrokenLinksInTar, boolean includeEmptyDirectories ,
		  File... files) throws Exception {
	  
	  // Maps real source folder path -> path used inside the archive; used to detect duplicates via symlinks.
	  Map<Path, Path> archivedPathsIncludedInTar = new HashMap<>();
	  
	  // Tracking lists used for reporting through TarTaskContext.
	  List<File> includedFiles = new ArrayList<>();
	  List<File> excludedFiles = new ArrayList<>();
	  
	  // Pre-compile glob patterns once instead of per file.
	  List<File> emptyDirectories = new ArrayList<>();
	  List<PathMatcher> excludeFileMatchers = getExcludeFileMatchers(excludeFilePatterns);
	  
	  // List of deferred symlinks to be processed after all real files are archived.
	  List<DeferredSymlink> deferredSymlinks = new ArrayList<>();

	  try (TarArchiveOutputStream out = getTarArchiveOutputStream(name); ) {
	  // Real files first so symlinks can be resolved against already-archived targets.
	  sortNonSymlinksFirst(files);
      for (File file : files) {
        addToArchive(out,sourceDirPath, file, ".", excludeFolders, excludeFileMatchers, ignoreBrokenLinksInTar , includeEmptyDirectories, archivedPathsIncludedInTar , includedFiles
        		, excludedFiles , emptyDirectories , deferredSymlinks , true );
      }
      
      // Retry links after normal traversal has populated the archived-target map.
      for (DeferredSymlink deferred : deferredSymlinks) {
        addToArchive(out, sourceDirPath, deferred.file, deferred.parentEntry,
            excludeFolders, excludeFileMatchers, ignoreBrokenLinksInTar,
            includeEmptyDirectories, archivedPathsIncludedInTar, includedFiles,
            excludedFiles, emptyDirectories, deferredSymlinks, false);
      }
      // Populate TarTaskContext inside the try block so that on success the list is
      // available to DmeSyncTarContentsFileTaskImpl. On exception it is not set
      TarTaskContext.setIncludedFiles(includedFiles);
      TarTaskContext.setExcludedFiles(excludedFiles);
      //  Populate TarTaskContext Empty directories list, so the tar taks can add the list to the database.
      
      TarTaskContext.setEmptyDirectories(emptyDirectories);
    }
	  
  }

  /**
   * Create a tar archive, optionally retaining empty directories.
   *
   * @param name the name of the tar file
   * @param sourceDirPath the path to the folder to be tarred.
   * @param excludeFolders list of folder names to exclude from tar
   * @param excludeFileMatchers list of patterns to exclude from the tar
   * @param ignoreBrokenLinksInTar whether broken links should be ignored
   * @param includeEmptyDirectories whether empty directories should be written as TAR entries
   * @param files the files to tar
   * @throws Exception if archive creation fails
   */
  public static void targz(String name, Path sourceDirPath, List<String> excludeFolders, List<String> excludeFilePatterns,
		  boolean ignoreBrokenLinksInTar,boolean includeEmptyDirectories, File... files) throws Exception {
	  
	  // Same flow as tar(), but the output stream is gzip-compressed.
	  Map<Path, Path> archivedPathsIncludedInTar = new HashMap<>();
	  List<File> includedFiles = new ArrayList<>();
	  List<File> excludedFiles = new ArrayList<>();
	  List<File> emptyDirectories = new ArrayList<>();
	  List<PathMatcher> excludeFileMatchers = getExcludeFileMatchers(excludeFilePatterns);
	  
	  // List of deferred symlinks to be processed after all real files are archived.
	  List<DeferredSymlink> deferredSymlinks = new ArrayList<>();
	  
	  try (TarArchiveOutputStream out = getTarGzArchiveOutputStream(name); ) {
	  // Real files first so symlinks can be resolved against already-archived targets.
	  sortNonSymlinksFirst(files);
      for (File file : files) {
        addToArchive(out, sourceDirPath, file, ".", excludeFolders, excludeFileMatchers, ignoreBrokenLinksInTar , includeEmptyDirectories, archivedPathsIncludedInTar , includedFiles
        		, excludedFiles , emptyDirectories , deferredSymlinks , true);
      }
      
   // Retry links after normal traversal has populated the archived-target map.
      for (DeferredSymlink deferred : deferredSymlinks) {
        addToArchive(out, sourceDirPath, deferred.file, deferred.parentEntry,
            excludeFolders, excludeFileMatchers, ignoreBrokenLinksInTar,
            includeEmptyDirectories, archivedPathsIncludedInTar, includedFiles,
            excludedFiles, emptyDirectories, deferredSymlinks, false);
      }
      // Populate TarTaskContext inside the try block so that on success the list is
      // available to DmeSyncTarContentsFileTaskImpl. On exception it is not set
      TarTaskContext.setIncludedFiles(includedFiles);
      TarTaskContext.setExcludedFiles(excludedFiles);
     // Populate TarTaskContext Empty directories list, so the tar taks can add the list to the database.
      TarTaskContext.setEmptyDirectories(emptyDirectories);
    }
	  
  }

  /**
   * Untar a tar file
   * @param name name of the tar file to untar
   * @param outFile the directory to untar to
   * @throws IOException on IO error
   */
  public static void untar(String name, File outFile) throws IOException {
    FileOutputStream out = null;
    try (TarArchiveInputStream in = getTarGzArchiveInputStream(name); ) {
      TarArchiveEntry entry;
      while ((entry = in.getNextTarEntry()) != null) {
        if (entry.isDirectory()) {
          continue;
        }
        
        File curfile = new File(outFile, entry.getName()).getCanonicalFile();
        if (!curfile.getPath().startsWith(outFile.getCanonicalPath())) {
            throw new IOException("Invalid tar entry: " + entry.getName());
          }
        File parent = curfile.getParentFile();
        if (!parent.exists()) {
          parent.mkdirs();
        }
        out = new FileOutputStream(curfile);
        IOUtils.copy(in, out);
        out.close();
      }
    } finally {
      try {
        if (out != null) out.close();
      } catch (IOException e) { //close quietly
      }
    }
  }

  /**
   * Delete the tar file from the work directory.
   * 
   * @param tarFile the tar file to be removed
   * @param workDir the work directory
   * @throws IOException on IO error
   */
  public static void deleteTarFile(String tarFile, String workDir , String doc) throws IOException {
    Path filePath = Paths.get(tarFile);
    Path basePath = Paths.get(workDir).toRealPath();

    // Make sure we are removing from the work directory ONLY
    if (!filePath.startsWith(basePath)) return;
    if (filePath == null || filePath.endsWith(basePath)) return;

    if (filePath.toFile().isFile()) {
      Files.deleteIfExists(filePath);
    }
    
  }
  
  public static void deleteTarAndParentsIfEmpty(String tarFile, String workDir , String doc) throws IOException {
	    Path filePath = Paths.get(tarFile);
	    Path basePath = Paths.get(workDir).toRealPath();

	    // Make sure we are removing from the work directory ONLY
	    if (!filePath.startsWith(basePath)) return;

	    //Delete the tar file and the parent dir until the work base directory if there are no other files
	    removeFileAndParentsIfEmpty(filePath, basePath , doc);
  }

  private static void removeFileAndParentsIfEmpty(Path path, Path basePath , String doc) throws IOException {
    if (path == null || path.endsWith(basePath)) return;

    if (path.toFile().isFile()) {
      Files.deleteIfExists(path);
    } else if (path.toFile().isDirectory()) {
      try {
        Files.delete(path);
        logger.info("{} Deleted the folder path", path);
      } catch (DirectoryNotEmptyException | NoSuchFileException e ) {
        //There could be common parent for the files being processed, the last one processing will remove the parent work folder.
        //Another thread might have removed it
        return;
      }
    }
    
      	removeFileAndParentsIfEmpty(path.getParent(), basePath , doc);

  }

  /**
   * List the immediate files under the tar folder.
   *
   * @param name the tar file name
   * @return list of path attributes
   * @throws IOException on IO error
   */
  public static List<HpcPathAttributes> listTar(String name) throws IOException {
    List<HpcPathAttributes> entries = new ArrayList<>();
    try (TarArchiveInputStream in = getTarGzArchiveInputStream(name)) {
      TarArchiveEntry entry;
      while (null != (entry = in.getNextTarEntry())) {
        if (!entry.isDirectory()) {
          Path entryPath = Paths.get(entry.getName());
          // Add entry
          HpcPathAttributes hpcEntry = new HpcPathAttributes();
          hpcEntry.setIsDirectory(false);
          hpcEntry.setIsFile(true);
          hpcEntry.setIsAccessible(true);
          hpcEntry.setExists(true);
          hpcEntry.setSize(entry.getSize());
          hpcEntry.setUpdatedDate(entry.getLastModifiedDate());
          hpcEntry.setTarEntry(entryPath.normalize().toString());
          Path path = Paths.get(name);
          hpcEntry.setAbsolutePath(name);
          hpcEntry.setName(path.getFileName().toString());
          entries.add(hpcEntry);
        }
      }
    }
    return entries;
  }
  
  /**
   * count the files  under the tar folder.
   *
   * @param path of the tar file name
   * @return number of files in tar
   * @throws IOException on IO error
   */
  public static int countFilesinTar(String name) throws IOException {
	  
	  try (TarFile tarFile = new TarFile(new File(name))) {
		  
		return tarFile!=null?tarFile.getEntries().size():0;     
		
	  }catch (IOException e) {
	      logger.info("{} have issues or corrupted"
	      		+ "", name ,e.getMessage());

          return 0; // Indicate that the TAR file could not be processed
      }
  }
  
  

  /**
   * Compress a file
   * 
   * @param name the name of the compressed file
   * @param file the file to compress
   * @throws IOException on IO error
   */
  public static void compress(String name, File file) throws IOException {
    try (GzipCompressorOutputStream out = getGzipCompressorOutputStream(name); ) {
    	try (FileInputStream in = new FileInputStream(file)) {
            IOUtils.copy(in, out);
        }
    }
  }
  
  private static TarArchiveInputStream getTarGzArchiveInputStream(String name) throws IOException {
    FileInputStream fileInputStream = new FileInputStream(name);
    BufferedInputStream bufferedInputStream = new BufferedInputStream(fileInputStream);
    GzipCompressorInputStream gzipInputStream = new GzipCompressorInputStream(bufferedInputStream);
    return new TarArchiveInputStream(gzipInputStream);
  }

  private static TarArchiveOutputStream getTarGzArchiveOutputStream(String name)
      throws IOException {
    FileOutputStream fileOutputStream = new FileOutputStream(name);
    BufferedOutputStream bufferedOutputStream = new BufferedOutputStream(fileOutputStream);
    GzipCompressorOutputStream gzipOutputStream =
        new GzipCompressorOutputStream(bufferedOutputStream);
    TarArchiveOutputStream taos = new TarArchiveOutputStream(gzipOutputStream);
    // TAR has an 8 gig file limit by default, this gets around that
    taos.setBigNumberMode(TarArchiveOutputStream.BIGNUMBER_POSIX);
    // TAR originally didn't support long file names, so enable the support for it
    taos.setLongFileMode(TarArchiveOutputStream.LONGFILE_POSIX);
    taos.setAddPaxHeadersForNonAsciiNames(true);
    return taos;
  }

  private static TarArchiveOutputStream getTarArchiveOutputStream(String name) throws IOException {
    FileOutputStream fileOutputStream = new FileOutputStream(name);
    BufferedOutputStream bufferedOutputStream = new BufferedOutputStream(fileOutputStream);
    TarArchiveOutputStream taos = new TarArchiveOutputStream(bufferedOutputStream);
    // TAR has an 8 gig file limit by default, this gets around that
    taos.setBigNumberMode(TarArchiveOutputStream.BIGNUMBER_POSIX);
    // TAR originally didn't support long file names, so enable the support for it
    taos.setLongFileMode(TarArchiveOutputStream.LONGFILE_POSIX);
    taos.setAddPaxHeadersForNonAsciiNames(true);
    return taos;
  }
  
  private static GzipCompressorOutputStream getGzipCompressorOutputStream(String name) throws IOException {
	    FileOutputStream fileOutputStream = new FileOutputStream(name);
	    BufferedOutputStream bufferedOutputStream = new BufferedOutputStream(fileOutputStream);
	    return new GzipCompressorOutputStream(bufferedOutputStream);
	  }

  /**
   * /**
   * Recursively adds supported files to the archive and records empty folders for reporting.
   * Excluded folders, files are checked before adding any directory entry or traversing their contents.
   * <p>
   * Behavior summary:
   * <ul>
   *   <li>Builds a TAR entry path using the current relative `dir` and file name.</li>
   *   <li>Resolves symbolic links and archives the resolved target content.</li>
   *   <li>Optionally skips broken/unreadable symlinks when `ignoreBrokenLinksInTar` is `true`.</li>
   *   <li>Avoids duplicate archive content for symlinks pointing to already archived real paths by preserving them as symlinks.</li>
   *   <li>Recursively traverses directories while honoring `excludeFolders` by exact folder name.</li>
   *   <li>Excluded the files based on the the pattern matching using excludeFileMatchers </li>
   *   <li>Tracks included and excluded items for task context reporting.</li>
   * </ul>
   *
   * @param out active TAR output stream
   * @param sourceDirPath the path to the original tar folder
   * @param file current file or directory to add
   * @param dir current relative path prefix used inside the TAR
   * @param excludeFolders list of directory names to exclude (exact name match)
   * @param excludeFilePatterns list of file patterns  to exclude
   * @param ignoreBrokenLinksInTar when `true`, broken or unreadable symlink targets are skipped
   * @param includeEmptyDirectories 
   * @param realPathsIncludedInTar set of canonical/real paths already added, used to prevent duplicates
   * @param includedFiles accumulator for files successfully included in TAR
   * @param excludedFiles accumulator for files skipped (for example broken symlinks when ignored)
   * @param emptyDirectories accumulator for empty directories encountered (whether or not they are added to TAR)
   * @param deferredSymlinks accumulator for symlinks whose targets are not yet archived, to be processed after all real files
   * @param deferUnresolvedSymlinks whether to defer unresolved symlinks for later processing
   * @throws Exception when a required file cannot be read, a symlink is broken and not ignored,
   *                   or TAR stream operations fail
   */
  private static void addToArchive(TarArchiveOutputStream out, Path sourceDirPath, File file, String dir, List<String> excludeFolders, List<PathMatcher> excludeFileMatchers,
		  
				boolean ignoreBrokenLinksInTar, boolean includeEmptyDirectories, Map<Path, Path> archivedPathsIncludedInTar , List<File> includedFiles , List<File> excludedFiles, List<File> emptyDirectories, List<DeferredSymlink> deferredSymlinks, boolean deferUnresolvedSymlinks ) throws Exception {

	  // Build the relative TAR entry name for this node.
		String entry = dir + File.separator + file.getName();
		Path path = file.toPath();

	  // Exclude files based on the provided TAR file patterns.
		 if (!Files.isDirectory(path) && matchesExcludedFile(entry, excludeFileMatchers)) {
		    logger.info("{} is excluded by TAR file pattern", entry);
		    return;
		  }
		 
		  
	  // Handle symbolic links explicitly to control broken links and duplicate links.
		if (Files.isSymbolicLink(path)) {
		 // Resolve symlink target to a real/canonical path.
			Path resolvedPath;
			
			// Attempt to resolve the symlink target, handling broken links according to the ignoreBrokenLinksInTar flag.
			try {
				resolvedPath = path.toRealPath();
			} catch (IOException e) {
				// Optionally skip broken links instead of failing archive creation.
				if (ignoreBrokenLinksInTar) {
					logger.warn("Skipping broken symbolic link {}", path);
					excludedFiles.add(file);
					return;
				}
				throw new Exception("Broken symbolic link detected: " + path, e);
			}
			
		  // Validate that resolved target is accessible.
			if (!Files.exists(resolvedPath) || !Files.isReadable(resolvedPath)) {
				
				// Optionally skip broken links instead of failing archive creation.
				if (ignoreBrokenLinksInTar) {
					logger.warn("Skipping unreadable symbolic link target {} -> {}", path, resolvedPath);
					excludedFiles.add(file);
					return;
				}
				// Fail the archive creation if the symlink target is inaccessible and not ignored.
				throw new Exception("Broken symbolic link detected: " + resolvedPath + " (target is inaccessible)");
			}
			
		 // Excluded directories are skipped before their children are visited.
			if (Files.isDirectory(resolvedPath) && excludeFolders != null && excludeFolders.contains(file.getName())) {
				logger.info("{} is excluded for tar", file.getName());
				return;
			}
			
		    // Preserve the link only when its target has already been archived.

			Path targetArchivePath = archivedPathsIncludedInTar.get(resolvedPath);
		    if (targetArchivePath != null) {
		    
		    	// If the symlink points to a directory, check if it is empty and record it for reporting.
				if (Files.isDirectory(resolvedPath)) {
					File[] targetChildren = resolvedPath.toFile().listFiles();
					if (targetChildren != null && targetChildren.length == 0) {
						emptyDirectories.add(file);
					}
				}
		      // Preserve the symbolic links exactly like in the source folder.
			logger.info(
						"Preserving the symbolic link {} because target is already included in normal traversal execution: {}",
						path, resolvedPath);
		      TarArchiveEntry linkEntry = new TarArchiveEntry(entry, TarConstants.LF_SYMLINK);
		      linkEntry.setLinkName(Files.readSymbolicLink(path).toString());
		      linkEntry.setModTime(file.lastModified());
		      out.putArchiveEntry(linkEntry);
		      out.closeArchiveEntry();
		      includedFiles.add(file);
		      return;
		    }
		    
		    if (deferUnresolvedSymlinks) {
		        // The target may be encountered later in the normal traversal.
		        deferredSymlinks.add(new DeferredSymlink(file, dir));
		        return;
		      }

		    // On the retry, the target was not archived; follow the link as before.
			// If symlink points to a directory, recurse into target contents.
			if (Files.isDirectory(resolvedPath)) {

				if (!Files.isReadable(resolvedPath)) {
					throw new Exception("No Read permission to " + resolvedPath);
				}
				// If empty folder, add the folder to list of empty folders and if includeEmptyDirectories is enabled ,add to the archive.
				File[] children = resolvedPath.toFile().listFiles();
				// Check
				int includedBefore = includedFiles.size();
				if (children != null) {
				if (children.length == 0) {
			       // Record empty folders for reporting whether or not they are added to the TAR.
					emptyDirectories.add(file);
					if (includeEmptyDirectories) {
						// TAR needs an explicit directory entry to preserve an empty folder on extraction.
						TarArchiveEntry directoryEntry = new TarArchiveEntry(entry + "/");
						directoryEntry.setModTime(file.lastModified());
						out.putArchiveEntry(directoryEntry);
						out.closeArchiveEntry();
						archivedPathsIncludedInTar.putIfAbsent(resolvedPath, Paths.get(entry).normalize());
						includedFiles.add(file);
					}
				} 
				// Recurse into the directory contents.
					for (File child : children) {
						addToArchive(out, sourceDirPath, child, entry, excludeFolders, excludeFileMatchers, ignoreBrokenLinksInTar, includeEmptyDirectories,
								archivedPathsIncludedInTar, includedFiles, excludedFiles, emptyDirectories , deferredSymlinks , deferUnresolvedSymlinks);
					}
			 }
				// uses the existing includedFiles list to tell whether directory traversal added anything in the above loop.
				if (includedFiles.size() > includedBefore) {
					archivedPathsIncludedInTar.putIfAbsent(resolvedPath, Paths.get(entry).normalize());
			    }
				return;
			}

		    // Store the resolved file contents under the symbolic link's archive path.
			out.putArchiveEntry(new TarArchiveEntry(resolvedPath.toFile(), entry));
			try (FileInputStream in = new FileInputStream(resolvedPath.toFile())) {
				IOUtils.copy(in, out);
			}
			out.closeArchiveEntry();
			archivedPathsIncludedInTar.putIfAbsent(resolvedPath, Paths.get(entry).normalize());
			includedFiles.add(file);
			return;
		}

	    // Regular file: write directly to TAR and add to included list.		
		if (file.isFile()) {
			Path realPath = path.toRealPath();
			

			out.putArchiveEntry(new TarArchiveEntry(file, entry));
			try (FileInputStream in = new FileInputStream(file)) {
				IOUtils.copy(in, out);
			}
			out.closeArchiveEntry();
			archivedPathsIncludedInTar.putIfAbsent(realPath, Paths.get(entry).normalize());
			includedFiles.add(file);
			
		// Directory exclusion by exact directory name.
		} else if (file.isDirectory() && excludeFolders != null && !excludeFolders.isEmpty()
				&& excludeFolders.contains(file.getName())) {
			logger.info("{} is excluded for tar", file.getName());
			
		// Directory recursion.
		} else if (file.isDirectory()) {
			
			// Check read permission before traversing the directory.
			if (!Files.isReadable(path)) {
				throw new Exception("No Read permission to " + file.getAbsolutePath());
			}
			
			File[] children = file.listFiles();
			int includedBefore = includedFiles.size();
			if (children != null) {
				if (children.length == 0) {
					// Record empty folders for reporting whether or not they are added to the TAR.
					emptyDirectories.add(file);
					if (includeEmptyDirectories) {
						// TAR needs an explicit directory entry to preserve an empty folder on extraction.
						TarArchiveEntry directoryEntry = new TarArchiveEntry(entry + "/");
						directoryEntry.setModTime(file.lastModified());
						out.putArchiveEntry(directoryEntry);
						out.closeArchiveEntry();
						archivedPathsIncludedInTar.putIfAbsent(path.toRealPath(), Paths.get(entry).normalize());
						includedFiles.add(file);
					}
				}
				sortNonSymlinksFirst(children);
				// Recurse into the directory contents.
				for (File child : children) {
					addToArchive(out, sourceDirPath, child, entry, excludeFolders, excludeFileMatchers, ignoreBrokenLinksInTar, includeEmptyDirectories,
							archivedPathsIncludedInTar , includedFiles , excludedFiles , emptyDirectories , deferredSymlinks , deferUnresolvedSymlinks  );
				}
				//uses the existing includedFiles list to tell whether directory traversal added anything in the above loop.
				if (includedFiles.size() > includedBefore) {
					archivedPathsIncludedInTar.putIfAbsent(path.toRealPath(), Paths.get(entry).normalize());
				 }
			}
		// Unsupported node type.
		} else {
			logger.error("{} is not supported", file.getName());
		}
  }
  
  
  
  public static long getDirectorySize(Path dir, List<String> excludeFolders , List<String> excludeFilePatterns) throws IOException {
		final long[] size = { 0 };
		final List<PathMatcher> excludeFileMatchers = getExcludeFileMatchers(excludeFilePatterns);

		
		try {

		Files.walkFileTree(dir, new SimpleFileVisitor<Path>() {
			@Override
			public FileVisitResult preVisitDirectory(Path folder, BasicFileAttributes attrs) {
				// Exclude folders based on the names
				if (excludeFolders != null
						&& excludeFolders.stream().anyMatch(f -> folder.getFileName().toString().equals(f))) {
				      logger.info("{} is excluded for file size calculation", folder.getFileName().toString());
					return FileVisitResult.SKIP_SUBTREE;
				}
				return FileVisitResult.CONTINUE;
			}

			@Override
			public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
				
				// Exclude the files if they match the patterns.
		        if (!Files.isDirectory(file) && matchesExcludedFile(file.toString(), excludeFileMatchers)) {
		          logger.info("{} is excluded by TAR file pattern for size calculation", file.toString());
		          return FileVisitResult.CONTINUE;
		        }

				 if (Files.isSymbolicLink(file)) {
                     try {
                         Path target = Files.readSymbolicLink(file);
                         Path resolved = file.getParent().resolve(target).normalize();
                         
                         if (Files.exists(resolved) && Files.isReadable(resolved)) {
                        	 size[0] += attrs.size();  // Valid symlink
                         } else {
                             logger.error("{} is not supported", file.toString());
                              // Broken or unreadable symlink
                         }
                     } catch (IOException e) {
                         logger.error("{} is not supported", file.toString());
                     	 // Couldn't resolve symlink
                     }
                 } else if (Files.isReadable(file)) {
                	 size[0] += attrs.size(); // Regular readable file
                 } else {
                     logger.error("{} is not readable", file.toString());
                 	// Not readable
                 }
				return FileVisitResult.CONTINUE;
			}

		});

		return size[0];
	} catch (IOException e) {
		logger.error("Failed to walk file tree for directory: {}", dir, e);
		throw e;
	}
  }
  
  public static boolean isSelectiveScanFileUpload(Path originalFilePath) {
	  return Files.isRegularFile(originalFilePath);
	  
  }
  
  /**
   * Filter out files with folder whose names start with any prefix in excludePrefixes.
   * @param File List of the folder/file in the Batch tarring folder 
   * @param multipleTarsExcludeFolderPrefixes 
   * @return List of files with excluded directory
   */
  public static File[] excludeBatchFoldersByPrefix(File[] files, String multipleTarsExcludeFolderPrefixes) {
	
	  List<String> excludePrefixes = multipleTarsExcludeFolderPrefixes == null || multipleTarsExcludeFolderPrefixes.isEmpty() ? null
				: new ArrayList<>(Arrays.asList(multipleTarsExcludeFolderPrefixes.split(",")));
		
	  return files = Arrays.stream(files).filter(f -> {
			if (!f.isDirectory())
				return true;

			String name = f.getName();
			return excludePrefixes.stream().filter(StringUtils::isNotBlank)
					.noneMatch(prefix -> name.startsWith(prefix));
		}).toArray(File[]::new);
  }
  
 	/**
 	 * Counts regular files under the provided list of File entries.
 	 * - If an entry is a file => counts 1
 	 * - If an entry is a directory => counts all nested regular files recursively
 	 *   while skipping any directory whose name matches exactly one of the
 	 *   provided excludeFolders (same semantics as tar creation).
 	 *
 	 * @param entries        List of files/folders
 	 * @param sourceDirPath of the folder to be tarred
 	 * @param excludeFolders List of folder names to exclude from counting
 	 * @param excludeFileMatchers List of filename patterns to be excluded from the archive
 	 * @return total files in that list of passed files/folders, honoring exclusions
 	 */
	public static long countRegularFilesRecursively(List<File> entries,
			 List<String> excludeFolders , List<String> excludeFileMatchers) throws Exception {
		if (entries == null || entries.isEmpty()) {
			return 0;
		}

		List<PathMatcher> matchers = getExcludeFileMatchers(excludeFileMatchers);
		long count = 0;
		for (File entry : entries) {
			if (entry == null || !entry.exists()) {
				continue;
			}
			if (entry.isFile()) {
				if (!matchesExcludedFile(entry.getAbsolutePath(), matchers)) {
				  count++;
				}
			} else if (entry.isDirectory()) {
				// Skip entire directory if its name is in the exclude list.
				if (excludeFolders != null && excludeFolders.contains(entry.getName())) {
					continue;
				}
				final long[] dirCount = new long[1];
				Path p = entry.toPath();
				// Walk directory tree and count regular files, skipping excluded subtrees.
				Files.walkFileTree(p, new SimpleFileVisitor<Path>() {
					@Override
					public FileVisitResult preVisitDirectory(Path folder, BasicFileAttributes attrs)
							throws IOException {
						if (excludeFolders != null
								&& excludeFolders.stream().anyMatch(f -> folder.getFileName().toString().equals(f))) {
							logger.info("{} is excluded for files count calculation", folder.getFileName().toString());
							return FileVisitResult.SKIP_SUBTREE;
						}
						return FileVisitResult.CONTINUE;
					}

					@Override
					public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
						if (attrs.isRegularFile()) {
							if (!matchesExcludedFile(file.toString(), matchers)) {
					              dirCount[0]++;
					            }
						}
						return FileVisitResult.CONTINUE;
					}
				});
				count += dirCount[0];
			}
		}
		return count;
	}
  /**
   * Builds a batch/grouping key for a folder name by splitting it using a configurable delimiter
   * and joining the first {@code level} segments.
   * Example:
   * folderName = { "1_11_3"}, delimiter = { "_"}, level = { 2}  => { "1_11"}
   * folderName = { "a-b-c-d"}, delimiter = { "-"}, level = { 3} => { "a-b-c"}
   *
   * @param folderName The input folder name to be grouped (e.g., {@code "1_11_3"}). Must be non-blank.
   * @param delimiter  The delimiter used to split the folder name into segments (e.g., { "_"}, { "-"}, { "."})
   * @param level      Number of segments (from the start of {@ folderName}) to include in the group key.
   *                   Must be {@code >= 1}. If {@code level} is greater than the number of segments in the name,
   *                   the result is {@link Optional#empty()}.
   * @return An {@link Optional} containing the derived group key, or {@link Optional#empty()} if the inputs are invalid
   *         (blank folderName/delimiter, level &lt; 1) or the folder name does not contain enough segments.
   */
  public static Optional<String> buildBatchGroupKey(String folderName, String delimiter, int level) {
	    if (StringUtils.isBlank(folderName)) return Optional.empty();
	    if (StringUtils.isBlank(delimiter)) return Optional.empty();
	    if (level < 1) return Optional.empty();

	    String[] parts = folderName.split(Pattern.quote(delimiter));
	    if (parts.length < level) return Optional.empty();

	    String key = String.join(delimiter, Arrays.copyOfRange(parts, 0, level));
	    if (StringUtils.isBlank(key)) return Optional.empty();

	    return Optional.of(key);
	}
  
  /**
   * Checks whether the given sourceDirLeafNode matches any folder name or pattern
   * present in the multipleTarsFolders string.
   * Example input for multipleTarsFolders:
   * "abc,folderstart*,*folderend"
   * @param multipleTarsFolders comma-separated folder names or patterns
   * @param sourceDirLeafNode folder name to check
   * @return true if sourceDirLeafNode matches any folder pattern, else false
   */
  public static boolean matchesAnyMultipleTarFolder(String multipleTarsFolders, String sourceDirLeafNode) {
      if (multipleTarsFolders == null || sourceDirLeafNode == null) {
          return false;
      }

      return Arrays.stream(multipleTarsFolders.split(","))
              .map(String::trim)
              .filter(s -> !s.isEmpty())
              .anyMatch(pattern -> matchesPattern(pattern, sourceDirLeafNode));
  }
  /**
   * Converts a wildcard pattern into regex and checks whether it matches
   * the given sourceDirLeafNode.
   */
  private static boolean matchesPattern(String pattern, String sourceDirLeafNode) {
      String regex = pattern
              .replace(".", "\\.")
              .replace("*", ".*");
      // Check if the sourceDirLeafNode matches the generated regex
      return sourceDirLeafNode.matches(regex);
  }
  
  /**
   * Converts a list of file exclusion patterns into PathMatcher objects for efficient matching.
   * @param excludeFilePatterns List of file patterns to exclude (e.g., "*.tmp", "logs/*")
   * @return List of PathMatcher objects corresponding to the provided patterns
   */
	private static List<PathMatcher> getExcludeFileMatchers(List<String> excludeFilePatterns) {
		
		List<PathMatcher> matchers = new ArrayList<>();
		// Convert each non-blank pattern into a PathMatcher using the "glob:" syntax.
		if (excludeFilePatterns != null) {
			for (String pattern : excludeFilePatterns) {
				if (StringUtils.isNotBlank(pattern)) {
					matchers.add(FileSystems.getDefault().getPathMatcher("glob:" + pattern.trim()));
				}
			}
		}
		return matchers;
	}

	/**
	 * Checks whether the given entry path matches any of the provided exclusion patterns.
	 * The matching is done against both the relative path and a nested path prefixed with "root".
	 *
	 * @param entry The relative path of the file/directory to check (e.g., "subdir/file.txt")
	 * @param excludeFileMatchers List of PathMatcher objects representing exclusion patterns
	 * @return true if the entry matches any exclusion pattern, false otherwise
	 */
	private static boolean matchesExcludedFile(String entry, List<PathMatcher> excludeFileMatchers) {
		// If there are no exclusion patterns, the entry cannot be excluded.
		if (excludeFileMatchers.isEmpty()) {
			return false;
		}
		
		// Normalize the entry path to use forward slashes and remove any leading "./"
		String normalizedEntry = entry.replace(File.separatorChar, '/');
		while (normalizedEntry.startsWith("./")) {
			normalizedEntry = normalizedEntry.substring(2);
		}
		
		// Create Path objects for both the relative entry and a nested entry prefixed with "root"
		Path relativeEntry = Paths.get(normalizedEntry);
		Path nestedEntry = Paths.get("root").resolve(relativeEntry);
		
		// Check if the entry matches any of the exclusion patterns, either as a relative path or as a nested path.
		return excludeFileMatchers.stream()
				.anyMatch(matcher -> matcher.matches(relativeEntry) || matcher.matches(nestedEntry));
	}
	
	/**
	 * sortNonSymlinksFirst : This method used to add the non symlinks first to the tar
	 * @param files
	 */
	private static void sortNonSymlinksFirst(File[] files) {
		  Arrays.sort(files, Comparator.comparing(file ->
		      Files.isSymbolicLink(file.toPath())));
		}
	
	/**
	 * Stores a symlink's source file and TAR parent path so the link can be
	 * processed after normal files and directories have been added.
	 */
	private static final class DeferredSymlink {
	  private final File file;
	  private final String parentEntry;

	  private DeferredSymlink(File file, String parentEntry) {
	    this.file = file;
	    this.parentEntry = parentEntry;
	  }
	}

  
}
