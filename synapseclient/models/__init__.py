# These are all of the models that are used by the Synapse client.
from synapseclient.models.activity import Activity, UsedEntity, UsedURL
from synapseclient.models.agent import (
    Agent,
    AgentPrompt,
    AgentSession,
    AgentSessionAccessLevel,
)
from synapseclient.models.annotations import Annotations
from synapseclient.models.curation import (
    AuthorizationMode,
    CurationTask,
    CurationTaskProperties,
    CurationTaskStatus,
    ExecutableTaskExecutionDetails,
    FileBasedMetadataTaskProperties,
    Grid,
    GridExecutionDetails,
    RecordBasedMetadataTaskProperties,
    RecordSetGenerationExecutionDetails,
    RecordSetGenerationExecutionProperties,
    SampleSheetGenerationExecutionDetails,
    SampleSheetGenerationExecutionProperties,
    SyncType,
    TaskExecutionDetails,
    TaskState,
    UnknownCurationTaskProperties,
    UnknownTaskExecutionDetails,
)
from synapseclient.models.dataset import Dataset, DatasetCollection, EntityRef
from synapseclient.models.docker import DockerRepository
from synapseclient.models.entityview import EntityView, ViewTypeMask
from synapseclient.models.evaluation import Evaluation
from synapseclient.models.file import File, FileHandle
from synapseclient.models.folder import Folder
from synapseclient.models.form import FormData, FormGroup
from synapseclient.models.link import Link
from synapseclient.models.materializedview import MaterializedView
from synapseclient.models.mixins.table_components import QueryMixin
from synapseclient.models.organization import (
    JSONSchema,
    Organization,
    SchemaOrganization,
)
from synapseclient.models.project import Project
from synapseclient.models.project_setting import ProjectSetting
from synapseclient.models.realm import IdentityProvider, Realm, RealmPrincipals
from synapseclient.models.recordset import RecordSet
from synapseclient.models.search_index import SearchIndex
from synapseclient.models.search_management import (
    ColumnAnalyzerOverride,
    ColumnAnalyzerOverrideEntry,
    SearchAutocompleteRequest,
    SearchConfigBinding,
    SearchConfiguration,
    SearchFieldValue,
    SearchHighlight,
    SearchHit,
    SearchIndexQuery,
    SearchQuery,
    SearchQueryPart,
    SynonymSet,
    TextAnalyzer,
)
from synapseclient.models.services import FailureStrategy
from synapseclient.models.storage_location import (
    StorageLocation,
    StorageLocationType,
    UploadType,
)
from synapseclient.models.submission import Submission
from synapseclient.models.submission_bundle import SubmissionBundle
from synapseclient.models.submission_status import SubmissionStatus
from synapseclient.models.submissionview import SubmissionView
from synapseclient.models.table import Table
from synapseclient.models.table_components import (
    ActionRequiredCount,
    AppendableRowSetRequest,
    Column,
    ColumnChange,
    ColumnExpansionStrategy,
    ColumnType,
    CsvTableDescriptor,
    EntityUpdateFailureCode,
    EntityUpdateResult,
    EntityUpdateResults,
    FacetType,
    JsonSubColumn,
    PartialRow,
    PartialRowSet,
    Query,
    QueryBundleRequest,
    QueryJob,
    QueryNextPageToken,
    QueryResult,
    QueryResultBundle,
    QueryResultOutput,
    Row,
    RowReference,
    RowReferenceSet,
    RowReferenceSetResults,
    RowSet,
    SchemaStorageStrategy,
    SelectColumn,
    SumFileSizes,
    TableSchemaChangeRequest,
    TableSchemaChangeResponse,
    TableSearchChangeRequest,
    TableSearchChangeResponse,
    TableUpdateRequest,
    TableUpdateResponse,
    TableUpdateTransaction,
    UnknownTableUpdateResponse,
    UploadToTableRequest,
    UploadToTableResult,
    table_update_response_from_dict,
)
from synapseclient.models.team import (
    MembershipInvitation,
    Team,
    TeamMember,
    TeamMembershipStatus,
)
from synapseclient.models.upload_destination import (
    ExternalGoogleCloudUploadDestination,
    ExternalObjectStoreUploadDestination,
    ExternalS3UploadDestination,
    ExternalUploadDestination,
    ProjectStorageLocationUsage,
    S3UploadDestination,
    UploadDestination,
)
from synapseclient.models.user import UserGroupHeader, UserPreference, UserProfile
from synapseclient.models.virtualtable import VirtualTable
from synapseclient.models.wiki import (
    WikiHeader,
    WikiHistorySnapshot,
    WikiOrderHint,
    WikiPage,
)

__all__ = [
    "Activity",
    "UsedURL",
    "UsedEntity",
    "Evaluation",
    "FailureStrategy",
    "File",
    "FileHandle",
    "Folder",
    "DockerRepository",
    "Link",
    "Project",
    "RecordSet",
    "Annotations",
    "Team",
    "TeamMember",
    "TeamMembershipStatus",
    "MembershipInvitation",
    "Realm",
    "RealmPrincipals",
    "IdentityProvider",
    "AuthorizationMode",
    "CurationTask",
    "CurationTaskStatus",
    "CurationTaskProperties",
    "FileBasedMetadataTaskProperties",
    "RecordBasedMetadataTaskProperties",
    "SampleSheetGenerationExecutionProperties",
    "RecordSetGenerationExecutionProperties",
    "UnknownCurationTaskProperties",
    "TaskState",
    "Grid",
    "GridExecutionDetails",
    "SyncType",
    "TaskExecutionDetails",
    "ExecutableTaskExecutionDetails",
    "SampleSheetGenerationExecutionDetails",
    "RecordSetGenerationExecutionDetails",
    "UnknownTaskExecutionDetails",
    "UserProfile",
    "UserPreference",
    "UserGroupHeader",
    "Agent",
    "AgentSession",
    "AgentSessionAccessLevel",
    "AgentPrompt",
    # EntityView models
    "EntityView",
    "ViewTypeMask",
    # Table models
    "SchemaStorageStrategy",
    "ColumnExpansionStrategy",
    "Table",
    "Column",
    "ColumnType",
    "SumFileSizes",
    "FacetType",
    "JsonSubColumn",
    "query_async",
    "query",
    "query_part_mask_async",
    "query_part_mask",
    "ColumnChange",
    "PartialRow",
    "PartialRowSet",
    # TableUpdateRequest models
    "TableUpdateRequest",
    "TableSchemaChangeRequest",
    "AppendableRowSetRequest",
    "UploadToTableRequest",
    "TableSearchChangeRequest",
    "TableUpdateTransaction",
    # TableUpdateResponse models
    "TableUpdateResponse",
    "EntityUpdateResults",
    "EntityUpdateResult",
    "EntityUpdateFailureCode",
    "RowReferenceSetResults",
    "RowReferenceSet",
    "RowReference",
    "UploadToTableResult",
    "TableSchemaChangeResponse",
    "TableSearchChangeResponse",
    "UnknownTableUpdateResponse",
    "table_update_response_from_dict",
    "CsvTableDescriptor",
    "MaterializedView",
    "VirtualTable",
    "ActionRequiredCount",
    "QueryBundleRequest",
    "QueryNextPageToken",
    "QueryResult",
    "QueryResultBundle",
    "QueryResultOutput",
    "QueryJob",
    "Query",
    "Row",
    "RowSet",
    "SelectColumn",
    # Dataset models
    "Dataset",
    "EntityRef",
    "DatasetCollection",
    # Submission models
    "Submission",
    "SubmissionBundle",
    "SubmissionStatus",
    "SubmissionView",
    # Wiki models
    "WikiPage",
    "WikiOrderHint",
    "WikiHistorySnapshot",
    "WikiHeader",
    # JSON Schema models
    "Organization",
    "SchemaOrganization",
    "JSONSchema",
    # Form models
    "FormGroup",
    "FormData",
    # Storage Location models
    "StorageLocation",
    "StorageLocationType",
    "UploadType",
    # Upload Destination models
    "UploadDestination",
    "S3UploadDestination",
    "ExternalS3UploadDestination",
    "ExternalGoogleCloudUploadDestination",
    "ExternalUploadDestination",
    "ExternalObjectStoreUploadDestination",
    "ProjectStorageLocationUsage",
    # Project Setting models
    "ProjectSetting",
    # SearchIndex / Search Management models
    "SearchIndex",
    "SearchIndexQuery",
    "SearchQuery",
    "SearchQueryPart",
    "SearchAutocompleteRequest",
    "SearchHit",
    "SearchFieldValue",
    "SearchHighlight",
    "SearchConfiguration",
    "SearchConfigBinding",
    "TextAnalyzer",
    "ColumnAnalyzerOverride",
    "ColumnAnalyzerOverrideEntry",
    "SynonymSet",
]

# Static methods to expose as functions
query_async = QueryMixin.query_async
query = QueryMixin.query
query_part_mask_async = QueryMixin.query_part_mask_async
query_part_mask = QueryMixin.query_part_mask
