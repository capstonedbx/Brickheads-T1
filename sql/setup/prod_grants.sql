-- Run once before the first prod deployment, as the owner of the catalog maven_market_uc.
-- The long ID is the application ID of the service principal sp-mm-cicd.

-- sp-mm-cicd builds and governs prod. MANAGE is needed for the masking and row filter policies:
-- ALL PRIVILEGES does not include it.
GRANT ALL PRIVILEGES ON CATALOG maven_market_uc TO `07a7b451-c441-4199-8a29-508e7d6d0420`;
GRANT MANAGE ON CATALOG maven_market_uc TO `07a7b451-c441-4199-8a29-508e7d6d0420`;

-- People only read prod. Changes come through GitHub.
GRANT USE CATALOG, USE SCHEMA, SELECT ON CATALOG maven_market_uc TO `mm_engineers`;

SHOW GRANTS ON CATALOG maven_market_uc;
