--------------------------------------------------------------------------------
-- DMESUPPORT-251 Enhance the automated report to have comments column for each record in the Run
-- Alter Table Statements to add  new column comments to Status Info table
-- @author <a href="mailto:manoja.koneru@nih.gov">Manoja Koneru</a>
--

-- STATUS_INFO Table
--------------------------------------------------------------------------------
ALTER TABLE DME_WFLOW_DB.STATUS_INFO ADD COMMENTS CLOB;

COMMENT ON COLUMN DME_WFLOW_DB.STATUS_INFO.COMMENTS IS 'Use the Comments column to provide helpful details about folder, such as listing empty folders or files that were not archived in folder if any.';