package gov.nih.nci.hpc.dmesync.util;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.opencsv.CSVParser;
import com.opencsv.CSVParserBuilder;
import com.opencsv.CSVReader;
import com.opencsv.CSVReaderBuilder;
import com.opencsv.exceptions.CsvValidationException;

import gov.nih.nci.hpc.dmesync.exception.DmeSyncMappingException;

public class CsvFileUtil {

	static final Logger logger = LoggerFactory.getLogger(CsvFileUtil.class);

	private CsvFileUtil() {
	}

	public static Map<String, Map<String, String>> parseBulkMetadataEntries(String metadataFile, String key)
			throws DmeSyncMappingException, IOException {

		if (StringUtils.isEmpty(metadataFile))
			return null;

		Map<String, Map<String, String>> metdataSheetMap = new HashMap<>();

        CSVParser parser = new CSVParserBuilder().withSeparator(detectDelimiter(metadataFile)).build(); 
 
		try (CSVReader reader = new CSVReaderBuilder
				(new FileReader(metadataFile)).withCSVParser(parser).build()) {
			// Read 1st row which is header row with attribute names
			String[] headers = reader.readNext();
			String[] row;
		    // Read all rows (skip 1st) and construct metadata map
			while ((row = reader.readNext()) != null) {
				String attrKey = null;
				int counter = 0;
				Map<String, String> rowMetadata = new HashMap<>();
				for (String attrName : headers) {
					String currentColumnvalue = row[counter];
					counter++;
					if (attrName.equalsIgnoreCase(key)) {
						attrKey = currentColumnvalue.trim();
						continue;
					}
					/*
					 * if (StringUtils.isNumeric(currentColumnvalue)) { double dv =
					 * Double.parseDouble(currentColumnvalue); if
					 * (HSSFDateUtil.isCellDateFormatted(currentCell)) { Date date =
					 * HSSFDateUtil.getJavaDate(dv); String df =
					 * currentCell.getCellStyle().getDataFormatString(); String strValue = new
					 * CellDateFormatter(df).format(date); rowMetadata.put(attrName.trim(),
					 * strValue); } else { DataFormatter dataFormatter = new DataFormatter(); String
					 * value = dataFormatter.formatCellValue(currentCell);
					 * rowMetadata.put(attrName.trim(), value); }
					 * 
					 * } else { if (currentColumnvalue != null && !currentColumnvalue.isEmpty())
					 * rowMetadata.put(attrName.trim(), currentColumnvalue.trim()); }
					 */

					if (currentColumnvalue != null && !currentColumnvalue.isEmpty())
						rowMetadata.put(attrName.trim(), currentColumnvalue.trim());

				}

				if (StringUtils.isNotBlank(attrKey))
					metdataSheetMap.put(attrKey, rowMetadata);

			}
		} catch (CsvValidationException | IOException e) {
			logger.error("Error reading metadata from csv  file {}", metadataFile);
			throw new DmeSyncMappingException("Error reading metadata from csv file", e);
		}
		return metdataSheetMap;
	}
	
	/**
	 * Parses a delimited metadata file and creates a metadata map with composite key
	 * The input file delimiter is auto detected (`,` or `\\t`\). The first row is
	 * treated as headers and must contain both key columns. For each data row, all
	 * non empty values are stored as attribute/value pairs
	 *
	 * @param metadataFile path to the metadata file (CSV or tab-delimited)
	 * @param key1 name of the column used as first key for the rows in the metadata map. 
	 * @param key2 name of the column used as second key for the rows in the metadata map. 
	 * @return a map keyed by `key1Value_key2Value`, where each value is in the form of a map of attribute/value pairs.
	 *         returns `null` when `metadataFile` is empty
	 * @throws DmeSyncMappingException if required headers are missing or parsing fails
	 * @throws IOException if the file cannot be read or delimiter detection fails
	 */
	
	public static Map<String, Map<String, String>> parseBulkMetadataEntries(String metadataFile, String key1,
			String key2) throws DmeSyncMappingException, IOException {
		
		// Return early when no input file is provided.
		if (StringUtils.isEmpty(metadataFile))
			return null;
		
		// Output Metadata map
		Map<String, Map<String, String>> metadataMap = new HashMap<>();
		
		// Build CSV parser with detected delimiter.
		CSVParser parser = new CSVParserBuilder().withSeparator(detectDelimiter(metadataFile)).build();
		try (BufferedReader input = new BufferedReader(new java.io.InputStreamReader(
				new java.io.FileInputStream(metadataFile), java.nio.charset.StandardCharsets.UTF_8));
				CSVReader reader = new CSVReaderBuilder(input).withCSVParser(parser).build()) {
			input.mark(1);
			
			// Skip UTF\-8 BOM when present.
			if (input.read() != '\uFEFF') {
				input.reset();
			}
			String[] headers = reader.readNext();
			
			// Read header row and validate required key columns.
			if (headers == null || !containsHeader(headers, key1) || !containsHeader(headers, key2)) {
				throw new DmeSyncMappingException("Key: " + key1 + " or Key: " + key2 + " header column is missing");
			}
			String[] row;
			
			 // Iterate over all data rows.
			while ((row = reader.readNext()) != null) {
				String keyValue1 = null;
				String keyValue2 = null;
				Map<String, String> rowMetadata = new HashMap<>();
				for (int i = 0; i < headers.length && i < row.length; i++) {
					String header = headers[i].trim();
					String value = row[i] == null ? null : row[i].trim();
					
					// Capture values for composite key columns.
					if (header.equalsIgnoreCase(key1)) {
						keyValue1 = value;
					} else if (header.equalsIgnoreCase(key2)) {
						keyValue2 = value;
					}
					
					// Keep only non empty values in row metadata.
					if (value != null && !value.isEmpty()) {
						rowMetadata.put(header, value);
					}
				}
				
				// Add row only when both key parts are present.
				if (StringUtils.isNotBlank(keyValue1) && StringUtils.isNotBlank(keyValue2)) {
					metadataMap.put(keyValue1 + "_" + keyValue2, rowMetadata);
				}
			}
		} catch (CsvValidationException | IOException e) {
			logger.error("Error reading metadata from csv file {}", metadataFile);
			throw new DmeSyncMappingException("Error reading metadata from csv file", e);
		}
		return metadataMap;
	}
	
	/**
	 * Checks whether a header list contains the expected header case-insensitive.
	 *
	 * @param headers header array from the metadata file
	 * @param expectedHeader header name to find
	 * @return `true` when the expected header exists; otherwise `false`
	 */
	private static boolean containsHeader(String[] headers, String expectedHeader) {
		for (String header : headers) {
			if (header.trim().equalsIgnoreCase(expectedHeader)) {
				return true;
			}
		}
		return false;
	}

	/**
	 * Detects the delimiter used by the metadata file by inspecting the first line.
	 * Supports comma and tab delimiters.
	 *
	 * @param filename metadata file path
	 * @return detected delimiter character
	 * @throws IOException when delimiter cannot be detected or file cannot be read
	 */
	private static char detectDelimiter(String filename) throws IOException {
		try (BufferedReader br = new BufferedReader(new FileReader(filename))) {
			String line = br.readLine();
			if (line != null) {
				if (line.contains(",")) {
					return ',';
				} else if (line.contains("\t")) {
					return '\t';
				}
			}
		}
		throw new IOException("Unable to detect delimiter");
	}

}
