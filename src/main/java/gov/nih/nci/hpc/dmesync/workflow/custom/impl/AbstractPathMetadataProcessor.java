package gov.nih.nci.hpc.dmesync.workflow.custom.impl;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.commons.lang3.StringUtils;
import org.apache.tika.exception.TikaException;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.parser.AutoDetectParser;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.parser.Parser;
import org.apache.tika.sax.BodyContentHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.xml.sax.SAXException;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import gov.nih.nci.hpc.dmesync.DmeSyncWorkflowServiceFactory;
import gov.nih.nci.hpc.dmesync.domain.CollectionNameMapping;
import gov.nih.nci.hpc.dmesync.domain.MetadataMapping;
import gov.nih.nci.hpc.dmesync.exception.DmeSyncMappingException;
import gov.nih.nci.hpc.dmesync.util.CsvFileUtil;
import gov.nih.nci.hpc.dmesync.util.ExcelUtil;
import gov.nih.nci.hpc.dmesync.workflow.DmeSyncPathMetadataProcessor;
import gov.nih.nci.hpc.dmesync.workflow.MessageService;
import gov.nih.nci.hpc.domain.metadata.HpcBulkMetadataEntry;
import gov.nih.nci.hpc.domain.metadata.HpcMetadataEntry;
import gov.nih.nci.hpc.domain.metadata.HpcMetadataValidationRule;

public abstract class AbstractPathMetadataProcessor implements DmeSyncPathMetadataProcessor {

  protected static final String COLLECTION_TYPE_ATTRIBUTE = "collection_type";
	
  @Value("${dmesync.db.access:local}")
  private String access;
  
  @Value("${dmesync.doc.name}")
  private String doc;
  
  @Value("${dmesync.destination.base.dir}")
  protected String destinationBaseDir;
  
  @Autowired DmeSyncWorkflowServiceFactory dmeSyncWorkflowService;
  
  @Autowired
  MessageService messageService;
  
  Map<String, Map<String, String>> metadataMap = null;
  
  Map<String, Map<String, String>> piMetadataMap = null;
  
  Map<String, Map<String, String>> metadataMapWithTwoKeys = null;
  
  List<HpcMetadataValidationRule> metaDataEntries = new ArrayList<HpcMetadataValidationRule>();
  


  protected static ThreadLocal<Map<String, Map<String, String>>> threadLocalMap = new ThreadLocal<Map<String, Map<String, String>>>() {
    @Override
    protected HashMap<String, Map<String, String>> initialValue() {
        return new HashMap<>();
    }
  };
  
  final Logger logger = LoggerFactory.getLogger(getClass().getName());

  
  public String getCollectionMappingValue(String key, String collectionType, String doc)
      throws DmeSyncMappingException {

    //Retrieve collection name mapping for a given key and collection type
    CollectionNameMapping collectionNameMapping =
        dmeSyncWorkflowService.getService(access).findCollectionNameMappingByMapKeyAndCollectionTypeAndDoc(key, collectionType, doc);

    if (collectionNameMapping == null) {
      String msg =
          "CollectionType "
              + collectionType
              + " with key "
              + key
              + " does not have mapping in collectionNameMapping";
      logger.error(msg);
      throw new DmeSyncMappingException(msg);
    }

    return collectionNameMapping.getMapValue();
  }

  public HpcBulkMetadataEntry populateStoredMetadataEntries(
      HpcBulkMetadataEntry bulkMetadataEntry, String collectionType, String collectionName, String doc) {

    //Retrieve custom metadata mapping if present
    List<MetadataMapping> metadataMappings =
        dmeSyncWorkflowService.getService(access).findAllMetadataMappingByCollectionTypeAndCollectionNameAndDoc(collectionType, collectionName, doc);
    if (metadataMappings != null && !metadataMappings.isEmpty()) {
      for (MetadataMapping mappingEntry : metadataMappings) {
        bulkMetadataEntry
            .getPathMetadataEntries()
            .add(createPathEntry(mappingEntry.getMetaDataKey(), mappingEntry.getMetaDataValue()));
      }
    } else {
      String msg =
          "No metadata entries found for CollectionType "
              + collectionType
              + " and CollectionName "
              + collectionName;
      logger.info(msg);
    }

    return bulkMetadataEntry;
  }
  
  public HpcBulkMetadataEntry populateTemplateMetadataEntries(
	      HpcBulkMetadataEntry bulkMetadataEntry, String collectionType, String collectionName) {

    //Retrieve and populate required metadata
	Map<String, String> mandatoryEntryMap = metadataMap.get(collectionType + "_Required");
	for(Map.Entry<String, String> entry : mandatoryEntryMap.entrySet()) {
		if(metadataMap.get(collectionName) != null && metadataMap.get(collectionName).get(entry.getKey()) != null)
			bulkMetadataEntry
	        .getPathMetadataEntries()
	        .add(createPathEntry(entry.getValue(), metadataMap.get(collectionName).get(entry.getKey())));
		else {
	      String msg =
	              "No metadata entries found for CollectionType "
	                  + collectionType
	                  + " and CollectionName "
	                  + collectionName;
	      logger.error(msg);
		}
    }
	//Retrieve and populate optional metadata
	Map<String, String> optionalEntryMap = metadataMap.get(collectionType + "_Optional");
	if(optionalEntryMap != null) {
		for(Map.Entry<String, String> entry : optionalEntryMap.entrySet()) {
			if(metadataMap.get(collectionName) != null && metadataMap.get(collectionName).get(entry.getKey()) != null)
				bulkMetadataEntry
		        .getPathMetadataEntries()
		        .add(createPathEntry(entry.getValue(), metadataMap.get(collectionName).get(entry.getKey())));
	    }
	}
    
    return bulkMetadataEntry;
  }

  public HpcMetadataEntry createPathEntry(String key, String value) {
    HpcMetadataEntry pathEntry = new HpcMetadataEntry();
    pathEntry.setAttribute(key);
    pathEntry.setValue(value);

    return pathEntry;
  }
  
  public HpcMetadataEntry createPathEntry(String key, String value, String dateFormat) {
	    HpcMetadataEntry pathEntry = new HpcMetadataEntry();
	    pathEntry.setAttribute(key);
	    pathEntry.setValue(value);
	    pathEntry.setDateFormat(dateFormat);

	    return pathEntry;
  }
  
  public String getAttrValueWithKey(String rowKey, String attrKey) {
	String key = null;
	if(threadLocalMap.get() == null)
	  return null;
	for (String partialKey : threadLocalMap.get().keySet()) {
		if (StringUtils.contains(rowKey, partialKey)) {
	      key = partialKey;
	      break;
	    }
    }
	if(StringUtils.isEmpty(key)) {
      logger.error("Excel mapping not found for {}", rowKey);
      return null;
    }
    return (threadLocalMap.get().get(key) == null? null : threadLocalMap.get().get(key).get(attrKey));
  }
  
  public String getAttrValueWithExactKey(String key, String attrKey) {
	if(StringUtils.isEmpty(key)) {
      logger.error("Excel mapping not found for {}", key);
      return null;
    }
    return (threadLocalMap.get().get(key) == null? null : threadLocalMap.get().get(key).get(attrKey));
  }
  
  public Map<String, Map<String, String>> loadMetadataFile(String metadataFile, String key) throws DmeSyncMappingException {
      return ExcelUtil.parseBulkMetadataEntries(metadataFile, key);
  }
  
  public Map<String, Map<String, String>> loadCsvMetadataFile(String metadataFile, String key) throws DmeSyncMappingException , IOException{
      return CsvFileUtil.parseBulkMetadataEntries(metadataFile, key);
  }
  
  public Map<String, Map<String, String>> loadCsvMetadataFile(String metadataFile, String key1, String key2)
	      throws DmeSyncMappingException, IOException {
	      return CsvFileUtil.parseBulkMetadataEntries(metadataFile, key1, key2);
}
  
  public Map<String, Map<String, String>> loadJsonMetadataFile(String metadataFile, String key)
		 throws DmeSyncMappingException {
	ObjectMapper mapper = new ObjectMapper();
	Map<String, Map<String, String>> metdataMap = new HashMap<>();

	try {
		JsonNode rootNode = mapper.readTree(new File(metadataFile));
		if (rootNode.isObject()) {
			Iterator<String> iter = rootNode.fieldNames();
			Map<String, String> metadata = new HashMap<>();
			while (iter.hasNext()) {
				String nodeName = iter.next();
				JsonNode node = rootNode.path(nodeName);
				metadata.put(nodeName, node.asText());
			}
			metdataMap.put(key, metadata);
		}
	} catch (JsonProcessingException e) {
		throw new DmeSyncMappingException("Failed to load json metadata from file");
	} catch (IOException e) {
		throw new DmeSyncMappingException("Failed to parse json metadata from file");
	}
	return metdataMap;
  }
  
 /**
   * Reads the JSON file and returns a map containing all entries with the specified key.
   *
   * @param filePath Path to the JSON file.
   * @param key      The key to filter the entries by.
   * @return A map containing all entries for the provided key.
   * @throws IOException If there's an issue reading the file or parsing the JSON.
 * @throws DmeSyncMappingException 
   */
  public Map<String, Map<String, String>> loadAttributesJsonMetadataFile(String filePath, String key,  Map<String, Map<String, String>> metdataMap) throws  DmeSyncMappingException {
	  
	  ObjectMapper mapper = new ObjectMapper();
	  
	  try {
      // Read the JSON into a JsonNode
      JsonNode rootNode = mapper.readTree(new File(filePath));

      // Extract the metadataEntries array from the root node
      JsonNode metadataEntries = rootNode.path("metadataEntries");

      // Iterate through the metadataEntries and collect all entries 
      if (metadataEntries.isArray()) {
          Iterator<JsonNode> elements = metadataEntries.iterator();
          Map<String, String> innerMap = new HashMap<>();
          while (elements.hasNext()) {
              JsonNode entry = elements.next();

              if (entry.has("attribute")) {
                  // Create a map with the "value" from the entry
                  innerMap.put(entry.get("attribute").asText(), entry.get("value").asText());

                 
              }
          }
          if (metdataMap.containsKey(key)) {
              Map<String, String> existingPairs = metdataMap.get(key); 
              innerMap.putAll(existingPairs);              
          }
          // Add the entry to the result map (allowing for multiple entries with the same key)
          metdataMap.put(key, innerMap);
      }
	  }catch (JsonProcessingException e) {
			throw new DmeSyncMappingException("Failed to load json metadata from file");
	  } catch (IOException e) {
			throw new DmeSyncMappingException("Failed to parse json metadata from file");
	  }
      return metdataMap;
  }

  
  public Map<String, Map<String, String>> loadMetadataFile(String metadataFile, String key1, String key2) throws DmeSyncMappingException {
    return ExcelUtil.parseBulkMetadataEntries(metadataFile, key1, key2);
  }

  public List<HpcMetadataEntry> extractMetadataFromFile(File dataObjectFile) throws DmeSyncMappingException {
      Parser parser = new AutoDetectParser();
      Metadata extractedMetadata = new Metadata();

      try (InputStream dataObjectInputStream = new FileInputStream(dataObjectFile)) {
          // Extract metadata from the file.
          parser.parse(dataObjectInputStream, new BodyContentHandler(), extractedMetadata, new ParseContext());

          // Map the Tika extracted metadata to HPC metadata entry list.
          List<HpcMetadataEntry> metadataEntries = new ArrayList<>();
          for (String name : extractedMetadata.names()) {
              HpcMetadataEntry metadataEntry = new HpcMetadataEntry();
              metadataEntry.setAttribute(name);
              metadataEntry.setValue(extractedMetadata.get(name));
              metadataEntries.add(metadataEntry);
          }

          return metadataEntries;

      } catch (IOException | SAXException | TikaException e) {
          throw new DmeSyncMappingException("Failed to extract metadata from file");

      }
  }
  
	public String getAttrValueFromMetadataMap(String rowKey, String attrKey) {

		String key = null;
		if (metadataMap == null)
			return null;
		for (String partialKey : metadataMap.keySet()) {
			if (StringUtils.contains(rowKey, partialKey)) {
				key = partialKey;
				break;
			}
		}
		if (StringUtils.isEmpty(key)) {
			logger.error("Excel mapping not found for {}", rowKey);
			return null;
		}
		return (metadataMap.get(key) == null ? null : metadataMap.get(key).get(attrKey));
	}
	
	public String getAttrValueWithExactKeyFromMetadataMap(String key, String attrKey) {

		if (metadataMap == null)
			return null;
		if (StringUtils.isEmpty(key)) {
			logger.error("Excel mapping not found for {}", key);
			return null;
		}
		return (metadataMap.get(key) == null ? null : metadataMap.get(key).get(attrKey));
	}
  
	public String getAttrValueFromPIMetadataMap(String key, String attrKey) {
		if (StringUtils.isEmpty(key)) {
			logger.error("Excel mapping not found for {}", key);
			return null;
		}
		return (piMetadataMap.get(key) == null ? null : piMetadataMap.get(key).get(attrKey));
	}
	
	public String getAttrValueWithParitallyMatchingKeyFromMapWithTwoKeys(String partialKey, String attrKey) throws DmeSyncMappingException {
	    String key = null;
	    
	    if (metadataMapWithTwoKeys == null || metadataMapWithTwoKeys.isEmpty()) {
	    	return null;
	    }
	    for (Map.Entry<String, Map<String, String>> entry : metadataMapWithTwoKeys.entrySet()) {
	        if(StringUtils.contains(entry.getKey(), partialKey)) {
	          //Partial key match.
	          key = entry.getKey();
	          break;
	        }
	    }
	    if(StringUtils.isEmpty(key)) {
	      logger.error("Excel mapping not found for partial key {}", partialKey);
	      throw new DmeSyncMappingException("Excel mapping not found for " + partialKey);
	    }
	    String attrValue = metadataMapWithTwoKeys.get(key).get(attrKey);
	    return attrValue;
  }

   public String getAttrValueFromMetadataMap(String key1, String key2, String attrKey) {
		if(StringUtils.isEmpty(key1) || StringUtils.isEmpty(key2)) {
	      logger.error("Excel mapping not found for {}", key1 + key2);
	      return null;
	    }
	    return (metadataMapWithTwoKeys.get(key1 + "_" + key2) == null? null : metadataMapWithTwoKeys.get(key1 + "_" + key2).get(attrKey));
   }
   
   public boolean isArchiveReady(String key) {
	   
	   if (metadataMap == null || !metadataMap.containsKey(key)) {
 		   return false;
 	   }
	   String archiveStatus = getAttrValueWithExactKeyFromMetadataMap(key, "Archive");
		
	   if (StringUtils.isBlank(archiveStatus)) {
 		   return true;
 	   }
 	   return archiveStatus.trim().matches("(?i)^(archive|archived|yes|y|true|1)\\s*\\.?$");
   }
  
   /**
    * Adds metadata entries to the provided HpcBulkMetadataEntry based on the given validation rules and collection type.
    * @param bulkMetadataEntry
    * @param metadataFilePathKey
    * @param metaDataEntries
    * @param collectionType
    */
	public void addMetadataEntriesFromValidationRules(HpcBulkMetadataEntry bulkMetadataEntry,
			String metadataFilePathKey, List<HpcMetadataValidationRule> metaDataEntries, String collectionType) {

		if (bulkMetadataEntry == null || metaDataEntries == null || StringUtils.isBlank(collectionType)) {
			return;
		}

		for (HpcMetadataValidationRule rule : metaDataEntries) {
			if (rule == null || StringUtils.isBlank(rule.getAttribute())) {
				continue;
			}

			if (!isCollectionTypeMatch(rule, collectionType)) {
				continue;
			}

			String attribute = rule.getAttribute();
			String value =  getAttrValueWithExactKeyFromMetadataMap(metadataFilePathKey, attribute);

			// metadata map value takes precedence, and only fall back to rule.defaultValue when the map value is null/blank.
			if (StringUtils.isBlank(value) && StringUtils.isNotBlank(rule.getDefaultValue())) {
				       value = rule.getDefaultValue();
			 }
			
			// We have another validation function , so this function only add non mandatory values when value is not null
			if (!rule.getMandatory() && StringUtils.isBlank(value)) {
				continue;
			}

			if (StringUtils.isNotBlank(rule.getDateFormat())) {
				bulkMetadataEntry.getPathMetadataEntries().add(createPathEntry(attribute, value, detectDateFormat(value)));
			} else {
				bulkMetadataEntry.getPathMetadataEntries().add(createPathEntry(attribute, value));
			}
		}
	}
    
	/**
	 * Checks if the collection type matches any of the collection types specified in the validation rule.
	 * @param rule
	 * @param collectionType
	 * @return boolean indicating if there's a match
	 */
	public boolean isCollectionTypeMatch(HpcMetadataValidationRule rule, String collectionType) {
		if (rule.getCollectionTypes() == null || rule.getCollectionTypes().isEmpty()) {
			return false;
		}

		for (String value : rule.getCollectionTypes()) {
			if (StringUtils.equalsIgnoreCase(StringUtils.trim(value), collectionType)) {
				return true;
			}
		}
		return false;
	}
    
	/**
	 * Builds a HpcBulkMetadataEntry for a given collection path and name, adding metadata entries based on the provided validation rules.
	 * This method is used in the custom implementations to setup the metadata entries. Before calling this method, the metadata map , metadata entries should be loaded 
	 * by calling the cache methods getDMEMetadataModel(), getMetadataMap in DmeMetadataBuilder.
	 * If there are any derived values in the metadata they can be overrided in the custom implementation.
	 * @param collectionPath
	 * @param collectionName
	 * @param metadataFilePathKey
	 * @param metaDataEntries
	 * @return HpcBulkMetadataEntry containing the path and associated metadata entries
	 */
	public HpcBulkMetadataEntry buildPathEntries(String collectionPath, String collectionName, String metadataFilePathKey,
			List<HpcMetadataValidationRule> metaDataEntries) {
		HpcBulkMetadataEntry pathEntries = new HpcBulkMetadataEntry();
		pathEntries.getPathMetadataEntries().add(createPathEntry(COLLECTION_TYPE_ATTRIBUTE, collectionName));
		pathEntries.setPath(collectionPath);
		addMetadataEntriesFromValidationRules(pathEntries, metadataFilePathKey, metaDataEntries, collectionName);
		return pathEntries;
	}

	private String detectDateFormat(String value) {
		  if (StringUtils.isBlank(value)) {
		    return null;
		  }

		  String trimmedValue = StringUtils.trim(value);

		  Map<String, String> patterns = new LinkedHashMap<>();

		  patterns.put("MM/dd/yyyy", "\\d{2}/\\d{2}/\\d{4}");
		  patterns.put("yyyy/MM/dd", "\\d{4}/\\d{2}/\\d{2}");
		  patterns.put("MM-dd-yyyy", "\\d{2}-\\d{2}-\\d{4}");
		  patterns.put("yyyy-MM-dd", "\\d{4}-\\d{2}-\\d{2}");
		  patterns.put("MM/dd/yy", "\\d{2}/\\d{2}/\\d{2}");

		  for (Map.Entry<String, String> entry : patterns.entrySet()) {
		      if (trimmedValue.matches(entry.getValue())) {
		          return entry.getKey();
		      }
		  }


		  return null;
		}
}
