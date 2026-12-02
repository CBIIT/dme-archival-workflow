--------------------------------------------------------------------------------
-- DMESUPPORT-233 update include pattern for few docs in the consolidated docs framework
-- Alter Table Statements to add two new columns
-- @author <a href="mailto:manoja.koneru@nih.gov">Manoja Koneru</a>
--

-- DOC_SOURCE_RULE
--------------------------------------------------------------------------------
ALTER TABLE DOC_SOURCE_RULE ADD (
    INCLUDE_PATTERN_AUTO_UPDATE           CHAR(1) DEFAULT '0',
    INCLUDE_PATTERN_AUTO_UPDATE_STRATEGY  VARCHAR2(128)
);

COMMENT ON COLUMN DOC_SOURCE_RULE.INCLUDE_PATTERN_AUTO_UPDATE IS 'Indicates whether the framework should refresh INCLUDE_PATTERN automatically during doc execution. 1 = yes, 0 = no.';
COMMENT ON COLUMN DOC_SOURCE_RULE.INCLUDE_PATTERN_AUTO_UPDATE_STRATEGY IS 'Named strategy used by the framework to build the INCLUDE_PATTERN value during auto-refresh.';

-- Recreate the audit triggers so changes to the new columns are audited.
@@../create_doc_config_audit_triggers.sql
