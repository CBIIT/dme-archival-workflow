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
	 * Parses a delimited metadata file and indexes each row by the values in two columns.
	 * The returned map uses {@code key1Value_key2Value} as its key, with each row's
	 * non-empty columns represented as attribute/value pairs.
	 *
	 * @param metadataFile path to the CSV or tab-delimited metadata file
	 * @param key1 name of the column used to build the row key
	 * @param key2 name of the  column used to build the second row key
	 * @return metadata map indexed by the combined values of {@code key1} and {@code key2}
	 * @throws DmeSyncMappingException if either key column is missing or the file cannot be parsed
	 * @throws IOException if the file cannot be read or its delimiter cannot be detected
	 */
	
	public static Map<String, Map<String, String>> parseBulkMetadataEntries(
			String metadataFile, String key1, String key2) throws DmeSyncMappingException, IOException {
		if (StringUtils.isEmpty(metadataFile))
			return null;
		Map<String, Map<String, String>> metadataMap = new HashMap<>();
		CSVParser parser = new CSVParserBuilder().withSeparator(detectDelimiter(metadataFile)).build();
		try (BufferedReader input = new BufferedReader(new java.io.InputStreamReader(
 				new java.io.FileInputStream(metadataFile), java.nio.charset.StandardCharsets.UTF_8));
 				CSVReader reader = new CSVReaderBuilder(input).withCSVParser(parser).build()) {
 			input.mark(1);
 			if (input.read() != '\uFEFF') {
 				input.reset();
 			}
			String[] headers = reader.readNext();
			if (headers == null || !containsHeader(headers, key1) || !containsHeader(headers, key2)) {
				throw new DmeSyncMappingException(
						"Key: " + key1 + " or Key: " + key2 + " header column is missing");
			}
			String[] row;
			while ((row = reader.readNext()) != null) {
				String keyValue1 = null;
				String keyValue2 = null;
				Map<String, String> rowMetadata = new HashMap<>();
				for (int i = 0; i < headers.length && i < row.length; i++) {
					String header = headers[i].trim();
					String value = row[i] == null ? null : row[i].trim();
					if (header.equalsIgnoreCase(key1)) {
						keyValue1 = value;
					} else if (header.equalsIgnoreCase(key2)) {
						keyValue2 = value;
					}
					if (value != null && !value.isEmpty()) {
						rowMetadata.put(header, value);
					}
				}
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
	private static boolean containsHeader(String[] headers, String expectedHeader) {
		for (String header : headers) {
			if (header.trim().equalsIgnoreCase(expectedHeader)) {
				return true;
			}
		}
		return false;
	}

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
