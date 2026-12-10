"""
Constant variables for Synapse's concreteType
"""

# Concrete types for StorageLocationSettings
SYNAPSE_S3_STORAGE_LOCATION_SETTING = (
    "org.sagebionetworks.repo.model.project.S3StorageLocationSetting"
)
EXTERNAL_S3_STORAGE_LOCATION_SETTING = (
    "org.sagebionetworks.repo.model.project.ExternalS3StorageLocationSetting"
)
EXTERNAL_GCP_STORAGE_LOCATION_SETTING = (
    "org.sagebionetworks.repo.model.project.ExternalGoogleCloudStorageLocationSetting"
)
EXTERNAL_STORAGE_LOCATION_SETTING = (
    "org.sagebionetworks.repo.model.project.ExternalStorageLocationSetting"
)
EXTERNAL_OBJECT_STORAGE_LOCATION_SETTING = (
    "org.sagebionetworks.repo.model.project.ExternalObjectStorageLocationSetting"
)
PROXY_STORAGE_LOCATION_SETTINGS = (
    "org.sagebionetworks.repo.model.project.ProxyStorageLocationSettings"
)

# Concrete types for ProjectSettings
UPLOAD_DESTINATION_LIST_SETTING = (
    "org.sagebionetworks.repo.model.project.UploadDestinationListSetting"
)

# Concrete types for UploadDestinations
SYNAPSE_S3_UPLOAD_DESTINATION = (
    "org.sagebionetworks.repo.model.file.S3UploadDestination"
)
EXTERNAL_UPLOAD_DESTINATION = (
    "org.sagebionetworks.repo.model.file.ExternalUploadDestination"
)
EXTERNAL_S3_UPLOAD_DESTINATION = (
    "org.sagebionetworks.repo.model.file.ExternalS3UploadDestination"
)
EXTERNAL_GCP_UPLOAD_DESTINATION = (
    "org.sagebionetworks.repo.model.file.ExternalGoogleCloudUploadDestination"
)
EXTERNAL_OBJECT_STORE_UPLOAD_DESTINATION = (
    "org.sagebionetworks.repo.model.file.ExternalObjectStoreUploadDestination"
)

# Concrete types for FileHandles
EXTERNAL_OBJECT_STORE_FILE_HANDLE = (
    "org.sagebionetworks.repo.model.file.ExternalObjectStoreFileHandle"
)
EXTERNAL_FILE_HANDLE = "org.sagebionetworks.repo.model.file.ExternalFileHandle"
S3_FILE_HANDLE = "org.sagebionetworks.repo.model.file.S3FileHandle"

# Concrete types for Tables
ROW_REFERENCE_SET_RESULTS = (
    "org.sagebionetworks.repo.model.table.RowReferenceSetResults"
)
ENTITY_UPDATE_RESULTS = "org.sagebionetworks.repo.model.table.EntityUpdateResults"
TABLE_SCHEMA_CHANGE_RESPONSE = (
    "org.sagebionetworks.repo.model.table.TableSchemaChangeResponse"
)
TABLE_SCHEMA_CHANGE_REQUEST = (
    "org.sagebionetworks.repo.model.table.TableSchemaChangeRequest"
)
TABLE_SEARCH_CHANGE_RESPONSE = (
    "org.sagebionetworks.repo.model.table.TableSearchChangeResponse"
)
TABLE_SEARCH_CHANGE_REQUEST = (
    "org.sagebionetworks.repo.model.table.TableSearchChangeRequest"
)
TABLE_UPDATE_TRANSACTION_REQUEST = (
    "org.sagebionetworks.repo.model.table.TableUpdateTransactionRequest"
)
UPLOAD_TO_TABLE_REQUEST = "org.sagebionetworks.repo.model.table.UploadToTableRequest"
UPLOAD_TO_TABLE_RESULT = "org.sagebionetworks.repo.model.table.UploadToTableResult"

PARTIAL_ROW_SET = "org.sagebionetworks.repo.model.table.PartialRowSet"
APPENDABLE_ROWSET_REQUEST = (
    "org.sagebionetworks.repo.model.table.AppendableRowSetRequest"
)

COLUMN_MODEL = "org.sagebionetworks.repo.model.table.ColumnModel"
COLUMN_CHANGE = "org.sagebionetworks.repo.model.table.ColumnChange"

# EntityTypes
FILE_ENTITY = "org.sagebionetworks.repo.model.FileEntity"
FOLDER_ENTITY = "org.sagebionetworks.repo.model.Folder"
LINK_ENTITY = "org.sagebionetworks.repo.model.Link"
PROJECT_ENTITY = "org.sagebionetworks.repo.model.Project"
RECORD_SET_ENTITY = "org.sagebionetworks.repo.model.RecordSet"
TABLE_ENTITY = "org.sagebionetworks.repo.model.table.TableEntity"
DATASET_ENTITY = "org.sagebionetworks.repo.model.table.Dataset"
DATASET_COLLECTION_ENTITY = "org.sagebionetworks.repo.model.table.DatasetCollection"
ENTITY_VIEW = "org.sagebionetworks.repo.model.table.EntityView"
MATERIALIZED_VIEW = "org.sagebionetworks.repo.model.table.MaterializedView"
SUBMISSION_VIEW = "org.sagebionetworks.repo.model.table.SubmissionView"
VIRTUAL_TABLE = "org.sagebionetworks.repo.model.table.VirtualTable"
SEARCH_INDEX_ENTITY = "org.sagebionetworks.repo.model.search.table.SearchIndex"
DOCKER_REPOSITORY = "org.sagebionetworks.repo.model.docker.DockerRepository"

# Search Management
SEARCH_INDEX_QUERY = "org.sagebionetworks.repo.model.search.table.SearchIndexQuery"

# upload requests
MULTIPART_UPLOAD_REQUEST = "org.sagebionetworks.repo.model.file.MultipartUploadRequest"
MULTIPART_UPLOAD_COPY_REQUEST = (
    "org.sagebionetworks.repo.model.file.MultipartUploadCopyRequest"
)

# Activity/Provenance
USED_URL = "org.sagebionetworks.repo.model.provenance.UsedURL"
USED_ENTITY = "org.sagebionetworks.repo.model.provenance.UsedEntity"

# Agent
AGENT_CHAT_REQUEST = "org.sagebionetworks.repo.model.agent.AgentChatRequest"

# JSON Schema
GET_VALIDATION_SCHEMA_REQUEST = (
    "org.sagebionetworks.repo.model.schema.GetValidationSchemaRequest"
)
CREATE_SCHEMA_REQUEST = "org.sagebionetworks.repo.model.schema.CreateSchemaRequest"

# Query Table as a CSV
# https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/table/DownloadFromTableResult.html
QUERY_TABLE_CSV_REQUEST = (
    "org.sagebionetworks.repo.model.table.DownloadFromTableRequest"
)

# Query Table Bundle Request
# https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/table/QueryBundleRequest.html
QUERY_BUNDLE_REQUEST = "org.sagebionetworks.repo.model.table.QueryBundleRequest"

QUERY_RESULT = "org.sagebionetworks.repo.model.table.QueryResult"

QUERY_TABLE_CSV_RESULT = "org.sagebionetworks.repo.model.table.DownloadFromTableResult"

# Curation Task Types
CURATION_TASK = "org.sagebionetworks.repo.model.curation.CurationTask"
FILE_BASED_METADATA_TASK_PROPERTIES = (
    "org.sagebionetworks.repo.model.curation.metadata.FileBasedMetadataTaskProperties"
)
RECORD_BASED_METADATA_TASK_PROPERTIES = (
    "org.sagebionetworks.repo.model.curation.metadata.RecordBasedMetadataTaskProperties"
)
SAMPLE_SHEET_GENERATION_EXECUTION_PROPERTIES = (
    "org.sagebionetworks.repo.model.curation.execution."
    "SampleSheetGenerationExecutionProperties"
)
RECORD_SET_GENERATION_EXECUTION_PROPERTIES = (
    "org.sagebionetworks.repo.model.curation.execution."
    "RecordSetGenerationExecutionProperties"
)
GRID_EXECUTION_DETAILS = (
    "org.sagebionetworks.repo.model.curation.execution.GridExecutionDetails"
)
SAMPLE_SHEET_GENERATION_EXECUTION_DETAILS = (
    "org.sagebionetworks.repo.model.curation.execution."
    "SampleSheetGenerationExecutionDetails"
)
RECORD_SET_GENERATION_EXECUTION_DETAILS = (
    "org.sagebionetworks.repo.model.curation.execution."
    "RecordSetGenerationExecutionDetails"
)
COMPUTE_TASK_EXECUTION_REQUEST = (
    "org.sagebionetworks.repo.model.curation.ComputeTaskExecutionRequest"
)

# Download List
DOWNLOAD_LIST_MANIFEST_REQUEST = (
    "org.sagebionetworks.repo.model.download.DownloadListManifestRequest"
)

# Grid Session Types
CREATE_GRID_REQUEST = "org.sagebionetworks.repo.model.grid.CreateGridRequest"
DOWNLOAD_FROM_GRID_REQUEST = (
    "org.sagebionetworks.repo.model.grid.DownloadFromGridRequest"
)
GRID_RECORD_SET_EXPORT_REQUEST = (
    "org.sagebionetworks.repo.model.grid.GridRecordSetExportRequest"
)
LIST_GRID_SESSIONS_REQUEST = (
    "org.sagebionetworks.repo.model.grid.ListGridSessionsRequest"
)
LIST_GRID_SESSIONS_RESPONSE = (
    "org.sagebionetworks.repo.model.grid.ListGridSessionsResponse"
)
SYNCHRONIZE_GRID_REQUEST = "org.sagebionetworks.repo.model.grid.SynchronizeGridRequest"
GRID_CSV_IMPORT_REQUEST = "org.sagebionetworks.repo.model.grid.GridCsvImportRequest"
GRID_QUERY_JOB_REQUEST = "org.sagebionetworks.repo.model.grid.GridQueryJobRequest"

# Grid Query SelectItem Types
SELECT_BY_NAME = "org.sagebionetworks.repo.model.grid.query.SelectByName"
SELECT_ALL = "org.sagebionetworks.repo.model.grid.query.SelectAll"
COUNT_STAR = "org.sagebionetworks.repo.model.grid.query.function.CountStar"
SELECT_SELECTION = "org.sagebionetworks.repo.model.grid.query.SelectSelection"

# Grid Query Filter Types
ROW_VALIDATION_RESULT_FILTER = (
    "org.sagebionetworks.repo.model.grid.query.RowValidationResultFilter"
)
CELL_VALUE_FILTER = "org.sagebionetworks.repo.model.grid.query.CellValueFilter"
ROW_SELECTION_FILTER = "org.sagebionetworks.repo.model.grid.query.RowSelectionFilter"
ROW_IS_VALID_FILTER = "org.sagebionetworks.repo.model.grid.query.RowIsValidFilter"
ROW_ID_FILTER = "org.sagebionetworks.repo.model.grid.query.RowIdFilter"

UPLOAD_TO_TABLE_PREVIEW_REQUEST = (
    "org.sagebionetworks.repo.model.table.UploadToTablePreviewRequest"
)

# Realm identity provider types
SYNAPSE_IDENTITY_PROVIDER = (
    "org.sagebionetworks.repo.model.auth.SynapseIdentityProvider"
)
OAUTH_IDENTITY_PROVIDER = "org.sagebionetworks.repo.model.auth.OAuthIdentityProvider"
