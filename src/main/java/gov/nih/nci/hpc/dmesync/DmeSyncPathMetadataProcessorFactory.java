package gov.nih.nci.hpc.dmesync;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import gov.nih.nci.hpc.dmesync.workflow.DmeSyncPathMetadataProcessor;

@Component
public class DmeSyncPathMetadataProcessorFactory {
  @Autowired
  @Qualifier("default")
  private DmeSyncPathMetadataProcessor defaultProcessor;

  @Autowired
  @Qualifier("hitif")
  private DmeSyncPathMetadataProcessor hitifProcessor;

  @Autowired
  @Qualifier("cmm")
  private DmeSyncPathMetadataProcessor cmmProcessor;
  
  @Autowired
  @Qualifier("ncef")
  private DmeSyncPathMetadataProcessor ncefProcessor;
  
  @Autowired
  @Qualifier("ncep")
  private DmeSyncPathMetadataProcessor ncepProcessor;
  
  @Autowired
  @Qualifier("seer")
  private DmeSyncPathMetadataProcessor seerProcessor;
  
  @Autowired
  @Qualifier("sb")
  private DmeSyncPathMetadataProcessor sbProcessor;

  @Autowired
  @Qualifier("lcb")
  private DmeSyncPathMetadataProcessor lcbProcessor;
  
  @Autowired
  @Qualifier("compass")
  private DmeSyncPathMetadataProcessor compassProcessor;
  
  @Autowired
  @Qualifier("lrbge")
  private DmeSyncPathMetadataProcessor lrbgeProcessor;
  
  @Autowired
  @Qualifier("uob")
  private DmeSyncPathMetadataProcessor uobProcessor;
  
  @Autowired
  @Qualifier("nice")
  private DmeSyncPathMetadataProcessor niceProcessor;
  
  @Autowired
  @Qualifier("dbgap")
  private DmeSyncPathMetadataProcessor dbgapProcessor;
  
  @Autowired
  @Qualifier("ega")
  private DmeSyncPathMetadataProcessor egaProcessor;
  
  @Autowired
  @Qualifier("biobank")
  private DmeSyncPathMetadataProcessor biobankProcessor;
  
  @Autowired
  @Qualifier("dceg")
  private DmeSyncPathMetadataProcessor dcegProcessor;
  
  @Autowired
  @Qualifier("dceg-ltg")
  private DmeSyncPathMetadataProcessor dcegLtgProcessor;
  
  @Autowired
  @Qualifier("csb")
  private DmeSyncPathMetadataProcessor csbProcessor;
  
  @Autowired
  @Qualifier("template")
  private DmeSyncPathMetadataProcessor templateProcessor;
  
  @Autowired
  @Qualifier("mocha")
  private DmeSyncPathMetadataProcessor mochaProcessor;
  
  @Autowired
  @Qualifier("mocha-pdmr")
  private DmeSyncPathMetadataProcessor mochaPDMRProcessor;
  
  @Autowired
  @Qualifier("scaf")
  private DmeSyncPathMetadataProcessor scafProcessor;
  
  @Autowired
  @Qualifier("lcp")
  private DmeSyncPathMetadataProcessor lcpProcessor;
  
  @Autowired
  @Qualifier("pcl")
  private DmeSyncPathMetadataProcessor pclProcessor;
  
  @Autowired
  @Qualifier("pcl-retro")
  private DmeSyncPathMetadataProcessor pclRetroProcessor;
  
  @Autowired
  @Qualifier("gb")
  private DmeSyncPathMetadataProcessor gbProcessor;
  
  @Autowired
  @Qualifier("lcbg-sds")
  private DmeSyncPathMetadataProcessor lcbgSdsProcessor;
  
  @Autowired
  @Qualifier("lp-tns")
  private DmeSyncPathMetadataProcessor lpTnsProcessor;
  
  @Autowired
  @Qualifier("mgc")
  private DmeSyncPathMetadataProcessor mgcProcessor;
 
  @Autowired
  @Qualifier("next")
  private DmeSyncPathMetadataProcessor nextProcessor;
  
  @Autowired
  @Qualifier("cdsl")
  private DmeSyncPathMetadataProcessor cdslProcessor;
  
  @Autowired
  @Qualifier("dctd-pcl")
  private DmeSyncPathMetadataProcessor dctdPclProcessor;
  
  @Autowired
  @Qualifier("gb-omics")
  private DmeSyncPathMetadataProcessor gbOmicsProcessor;
  
  @Autowired
  @Qualifier("cio")
  private DmeSyncPathMetadataProcessor cioProcessor;

  @Autowired
  @Qualifier("pob")
  private DmeSyncPathMetadataProcessor pobCcdiProcessor;
  
  @Autowired
  @Qualifier("lco")
  private DmeSyncPathMetadataProcessor ccrLcoProcessor;
  
  @Autowired
  @Qualifier("ras")
  private DmeSyncPathMetadataProcessor rasLcoProcessor;
  
  @Autowired
  @Qualifier("nob")
  private DmeSyncPathMetadataProcessor nobProcessor;
 
  @Autowired
  @Qualifier("hao")
  private DmeSyncPathMetadataProcessor haoProcessor;
  
  @Autowired
  @Qualifier("lici-cis")
  private DmeSyncPathMetadataProcessor liciCisProcessor;
  
  @Autowired
  @Qualifier("dtb")
  private DmeSyncPathMetadataProcessor dtbProcessor;
  
  @Autowired
  @Qualifier("dctb-bbrb")
  private DmeSyncPathMetadataProcessor dctbBbrbProcessor;
  
  @Autowired
  @Qualifier("pob-tegs")
  private DmeSyncPathMetadataProcessor pobAnalysisProcessor;
  
  @Autowired
  @Qualifier("lbmb-cccs")
  private DmeSyncPathMetadataProcessor lbmbCccsProcessor;
  
  
 
  public DmeSyncPathMetadataProcessor getService(String doc) {
    if ("hitif".equals(doc)) {
      return hitifProcessor;
    } else if ("cmm".equals(doc)) {
      return cmmProcessor;
    } else if("ncef".equals(doc)) {
    	return ncefProcessor;
    }  else if("ncep".equals(doc)) {
        return ncepProcessor;
    } else if ("seer".equals(doc)){
    	return seerProcessor;
    } else if ("sb".equals(doc)){
    	return sbProcessor;
    } else if ("lcb".equals(doc)){
        return lcbProcessor;
    } else if ("compass".equals(doc)){
        return compassProcessor;
    } else if ("lrbge".equals(doc)){
        return lrbgeProcessor;
    } else if ("uob".equals(doc)){
        return uobProcessor;
    } else if ("nice".equals(doc)){
        return niceProcessor;
    } else if ("dbgap".equals(doc)){
      return dbgapProcessor;
    } else if ("ega".equals(doc)){
      return egaProcessor;
    } else if ("biobank".equals(doc)){
        return biobankProcessor;
    } else if ("dceg".equals(doc)){
        return dcegProcessor;
    } else if ("dceg-ltg".equals(doc)){
        return dcegLtgProcessor;
    }else if ("csb".equals(doc)){
        return csbProcessor;
    } else if ("template".equals(doc)){
        return templateProcessor;
    } else if ("mocha".equals(doc)){
        return mochaProcessor;
    } else if ("mocha-pdmr".equals(doc)){
        return mochaPDMRProcessor;
    } else if ("scaf".equals(doc)){
        return scafProcessor;
    } else if ("lcp".equals(doc)){
        return lcpProcessor;
    } else if ("pcl".equals(doc)){
        return pclProcessor;
    } else if ("pcl-retro".equals(doc)){
        return pclRetroProcessor;
    }  else if ("gb".equals(doc)){
        return gbProcessor;
    } else if ("lcbg-sds".equals(doc)){
        return lcbgSdsProcessor;
    } else if ("lp-tns".equals(doc)){
        return lpTnsProcessor;
    } else if ("mgc".equals(doc)){
        return mgcProcessor;
    } else if ("cdsl".equals(doc)){
        return cdslProcessor;
    } else if ("next".equals(doc)){
        return nextProcessor;
    } else if ("dctd-pcl".equals(doc)){
        return dctdPclProcessor;
    } else if ("gb-omics".equals(doc)){
        return gbOmicsProcessor;
    } else if ("cio".equals(doc)){
        return cioProcessor;
    } else if ("pob".equals(doc)){
        return pobCcdiProcessor;
    }else if ("lco".equals(doc)){
        return ccrLcoProcessor;
    }else if ("ras".equals(doc)) {
    	return rasLcoProcessor;
    }else if ("nob".equals(doc)) {
    	return nobProcessor;
    }else if ("hao".equals(doc)){
    	return haoProcessor;
    }else if ("lici-cis".equals(doc)){
    	return liciCisProcessor;
    }else if ("dtb".equals(doc)){
    	return dtbProcessor;
    }else if ("dctb-bbrb".equals(doc)){
    	return dctbBbrbProcessor;
    } else if ("pob-tegs".equals(doc)){
    	return pobAnalysisProcessor;
    } else if ("lbmb-cccs".equals(doc)){
    	return lbmbCccsProcessor;
    } else {
        return defaultProcessor;
    }
  }
}
