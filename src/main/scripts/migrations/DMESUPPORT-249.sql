--------------------------------------------------------------------------------
-- DMESUPPORT-248 Enhance TAR creation to preserve empty directories when configured
-- Alter Table Statements to add  new column
-- @author <a href="mailto:manoja.koneru@nih.gov">Manoja Koneru</a>
--

-- DOC_PREPROCESSING_RULE
--------------------------------------------------------------------------------

ALTER TABLE DOC_PREPROCESSING_RULE
    ADD (TAR_INCLUDE_EMPTY_DIRECTORIES CHAR(1) DEFAULT '0');
COMMENT ON COLUMN DOC_PREPROCESSING_RULE.TAR_INCLUDE_EMPTY_DIRECTORIES IS
    'Indicates whether empty directories should be written as TAR entries. 1 = yes, 0 = no. Empty directory paths are reported either way.';
    

ALTER TABLE DOC_PREPROCESSING_RULE ADD (TAR_EXCLUDE_FILES VARCHAR2(2048));
COMMENT ON COLUMN DOC_PREPROCESSING_RULE.TAR_EXCLUDE_FILES IS
    'Comma-separated glob patterns for files to exclude from tar processing, for example **/*slurm,**/*DS_Store,**/*log,**/*test,**/*stderr,**/*stdout,**/*outs.';