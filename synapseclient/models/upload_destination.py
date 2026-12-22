"""Models for the upload destination of an entity: where new uploads are stored."""

from dataclasses import dataclass
from typing import Any

from synapseclient.core.constants.concrete_types import (
    EXTERNAL_GCP_UPLOAD_DESTINATION,
    EXTERNAL_OBJECT_STORE_UPLOAD_DESTINATION,
    EXTERNAL_S3_UPLOAD_DESTINATION,
    EXTERNAL_UPLOAD_DESTINATION,
    SYNAPSE_S3_UPLOAD_DESTINATION,
)
from synapseclient.models.mixins.enum_coercion import EnumCoercionMixin
from synapseclient.models.storage_location import UploadType


@dataclass()
class ProjectStorageLocationUsage:
    """Represent the current size and limits for a single project storage location.

    Represents
    <https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/limits/ProjectStorageLocationUsage.html>.

    Attributes:
        storage_location_id: The ID of the storage location.
        sum_file_bytes: The total number of bytes, of files, currently associated
            with this project storage location.
        max_allowed_file_bytes: When missing, there is no limit for this project
            storage location. When set, this number represents the total number of
            allowed bytes for this project storage location. If the
            `sum_file_bytes` is greater than this value, then this project storage
            location is over its limit and all new uploads to this project storage
            location will be blocked.
        is_over_limit: When true, `sum_file_bytes` is greater than
            `max_allowed_file_bytes` and all new uploads to this project storage
            location will be blocked.
    """

    storage_location_id: int | None = None
    """The ID of the storage location."""

    sum_file_bytes: int | None = None
    """The total number of bytes, of files, currently associated with this project
    storage location."""

    max_allowed_file_bytes: int | None = None
    """When missing, there is no limit for this project storage location. When set,
    this number represents the total number of allowed bytes for this project
    storage location. If the `sum_file_bytes` is greater than this value, then this
    project storage location is over its limit and all new uploads to this project
    storage location will be blocked."""

    is_over_limit: bool | None = None
    """When true, `sum_file_bytes` is greater than `max_allowed_file_bytes` and all
    new uploads to this project storage location will be blocked."""

    def fill_from_dict(
        self, synapse_response: dict[str, Any]
    ) -> "ProjectStorageLocationUsage":
        """Converts a response from the REST API into this dataclass.

        Arguments:
            synapse_response: The response from the REST API.

        Returns:
            The ProjectStorageLocationUsage object.
        """
        self.storage_location_id = synapse_response.get("storageLocationId", None)
        self.sum_file_bytes = synapse_response.get("sumFileBytes", None)
        self.max_allowed_file_bytes = synapse_response.get("maxAllowedFileBytes", None)
        self.is_over_limit = synapse_response.get("isOverLimit", None)
        return self


@dataclass()
class UploadDestination(EnumCoercionMixin):
    """The upload destination contains information to start an upload of a file
    generated according to the underlying
    [StorageLocationSetting][synapseclient.models.StorageLocation].

    Represents
    <https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/file/UploadDestination.html>.
    `get_upload_destination` on a File or RecordSet returns the subclass that
    matches the destination's type:

    - [S3UploadDestination][synapseclient.models.S3UploadDestination]
    - [ExternalS3UploadDestination][synapseclient.models.ExternalS3UploadDestination]
    - [ExternalGoogleCloudUploadDestination][synapseclient.models.ExternalGoogleCloudUploadDestination]
    - [ExternalUploadDestination][synapseclient.models.ExternalUploadDestination]
    - [ExternalObjectStoreUploadDestination][synapseclient.models.ExternalObjectStoreUploadDestination]

    A destination of a type this client doesn't know is returned as an
    `UploadDestination`, with only these common attributes.

    Attributes:
        concrete_type: Indicates which implementation this object represents.
        storage_location_id: The unique id for the storage location, that points to
            the StorageLocationSetting.
        upload_type: The enumeration of possible upload types.
        banner: If set, the client should show this banner every time an upload is
            initiated.
        destination_project_id: The ID of the project where this file will be
            uploaded.
        project_storage_location_usage: Represent the current size and limits for a
            single project storage location.

    Example: Check where a file's folder uploads to
        &nbsp;
        Print the storage location ID, and the bucket when the destination is an
        external S3 bucket.
        ```python
        import synapseclient
        from synapseclient.models import ExternalS3UploadDestination, File

        syn = synapseclient.login()

        destination = File(id="syn123", download_file=False).get_upload_destination()
        print(destination.storage_location_id)
        if isinstance(destination, ExternalS3UploadDestination):
            print(destination.bucket)
        ```
    """

    _ENUM_FIELDS = {"upload_type": UploadType}

    concrete_type: str | None = None
    """Indicates which implementation this object represents."""

    storage_location_id: int | None = None
    """The unique id for the storage location, that points to the
    StorageLocationSetting."""

    upload_type: UploadType | None = None
    """The enumeration of possible upload types."""

    banner: str | None = None
    """If set, the client should show this banner every time an upload is
    initiated."""

    destination_project_id: str | None = None
    """The ID of the project where this file will be uploaded."""

    project_storage_location_usage: ProjectStorageLocationUsage | None = None
    """Represent the current size and limits for a single project storage
    location."""

    def fill_from_dict(self, synapse_response: dict[str, Any]) -> "UploadDestination":
        """Converts a response from the REST API into this dataclass.

        Arguments:
            synapse_response: The response from the REST API.

        Returns:
            The UploadDestination object.
        """
        self.concrete_type = synapse_response.get("concreteType", None)
        self.storage_location_id = synapse_response.get("storageLocationId", None)
        self.upload_type = synapse_response.get("uploadType", None)
        self.banner = synapse_response.get("banner", None)
        self.destination_project_id = synapse_response.get("destinationProjectId", None)
        usage = synapse_response.get("projectStorageLocationUsage", None)
        self.project_storage_location_usage = (
            ProjectStorageLocationUsage().fill_from_dict(usage) if usage else None
        )
        return self


@dataclass()
class S3UploadDestination(UploadDestination):
    """The upload destination contains information to start an upload to the
    default Synapse storage location that exists on Amazon S3. This destination is
    mapped from an S3StorageLocationSetting.

    Represents
    <https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/file/S3UploadDestination.html>.
    Has the attributes of [UploadDestination][synapseclient.models.UploadDestination],
    and these:

    Attributes:
        base_key: The optional base key, which acts as a prefix or a base folder.
        sts_enabled: Enables STS on this Storage Location.
    """

    base_key: str | None = None
    """The optional base key, which acts as a prefix or a base folder."""

    sts_enabled: bool | None = None
    """Enables STS on this Storage Location."""

    def fill_from_dict(self, synapse_response: dict[str, Any]) -> "S3UploadDestination":
        """Converts a response from the REST API into this dataclass.

        Arguments:
            synapse_response: The response from the REST API.

        Returns:
            The S3UploadDestination object.
        """
        super().fill_from_dict(synapse_response)
        self.base_key = synapse_response.get("baseKey", None)
        self.sts_enabled = synapse_response.get("stsEnabled", None)
        return self


@dataclass()
class ExternalS3UploadDestination(UploadDestination):
    """This upload destination contains information to start an upload to an
    external S3 bucket connected with Synapse. The destination is mapped from an
    ExternalS3StorageLocationSetting.

    Represents
    <https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/file/ExternalS3UploadDestination.html>.
    Has the attributes of [UploadDestination][synapseclient.models.UploadDestination],
    and these:

    Attributes:
        bucket: The bucket to use.
        base_key: The optional base key, which acts as a prefix or a base folder.
        sts_enabled: Enables STS on this Storage Location.
        endpoint_url: The s3 endpoint url (default: https://s3.amazonaws.com).
    """

    bucket: str | None = None
    """The bucket to use."""

    base_key: str | None = None
    """The optional base key, which acts as a prefix or a base folder."""

    sts_enabled: bool | None = None
    """Enables STS on this Storage Location."""

    endpoint_url: str | None = None
    """The s3 endpoint url (default: https://s3.amazonaws.com)."""

    def fill_from_dict(
        self, synapse_response: dict[str, Any]
    ) -> "ExternalS3UploadDestination":
        """Converts a response from the REST API into this dataclass.

        Arguments:
            synapse_response: The response from the REST API.

        Returns:
            The ExternalS3UploadDestination object.
        """
        super().fill_from_dict(synapse_response)
        self.bucket = synapse_response.get("bucket", None)
        self.base_key = synapse_response.get("baseKey", None)
        self.sts_enabled = synapse_response.get("stsEnabled", None)
        self.endpoint_url = synapse_response.get("endpointUrl", None)
        return self


@dataclass()
class ExternalGoogleCloudUploadDestination(UploadDestination):
    """This upload destination contains information to start an upload to an
    external Google Cloud Storage bucket connected with Synapse. The destination is
    mapped from an ExternalGoogleCloudStorageLocationSetting.

    Represents
    <https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/file/ExternalGoogleCloudUploadDestination.html>.
    Has the attributes of [UploadDestination][synapseclient.models.UploadDestination],
    and these:

    Attributes:
        bucket: The bucket to use.
        base_key: The optional base key, which acts as a prefix or a base folder.
    """

    bucket: str | None = None
    """The bucket to use."""

    base_key: str | None = None
    """The optional base key, which acts as a prefix or a base folder."""

    def fill_from_dict(
        self, synapse_response: dict[str, Any]
    ) -> "ExternalGoogleCloudUploadDestination":
        """Converts a response from the REST API into this dataclass.

        Arguments:
            synapse_response: The response from the REST API.

        Returns:
            The ExternalGoogleCloudUploadDestination object.
        """
        super().fill_from_dict(synapse_response)
        self.bucket = synapse_response.get("bucket", None)
        self.base_key = synapse_response.get("baseKey", None)
        return self


@dataclass()
class ExternalUploadDestination(UploadDestination):
    """This upload destination contains information to start an upload to an SFTP
    or HTTPS destination. The destination is mapped from an
    ExternalStorageLocationSetting.

    Represents
    <https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/file/ExternalUploadDestination.html>.
    Has the attributes of [UploadDestination][synapseclient.models.UploadDestination],
    and these:

    Attributes:
        url: The generated file URL for uploading to the external destination.
    """

    url: str | None = None
    """The generated file URL for uploading to the external destination."""

    def fill_from_dict(
        self, synapse_response: dict[str, Any]
    ) -> "ExternalUploadDestination":
        """Converts a response from the REST API into this dataclass.

        Arguments:
            synapse_response: The response from the REST API.

        Returns:
            The ExternalUploadDestination object.
        """
        super().fill_from_dict(synapse_response)
        self.url = synapse_response.get("url", None)
        return self


@dataclass()
class ExternalObjectStoreUploadDestination(UploadDestination):
    """The upload destination contains information necessary to start an upload to
    an S3 bucket not managed by Synapse. This destination is mapped from an
    ExternalObjectStorageLocationSetting.

    Represents
    <https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/file/ExternalObjectStoreUploadDestination.html>.
    Has the attributes of [UploadDestination][synapseclient.models.UploadDestination],
    and these:

    Attributes:
        bucket: The bucket to use.
        endpoint_url: Endpoint URL of the S3 service (for example:
            'https://s3.amazonaws.com').
        key_prefix_uuid: A UUID prefix used to identify the file to be uploaded.
            This field will have a new, unique value every time a new
            UploadDestination is retrieved.
    """

    bucket: str | None = None
    """The bucket to use."""

    endpoint_url: str | None = None
    """Endpoint URL of the S3 service (for example: 'https://s3.amazonaws.com')."""

    key_prefix_uuid: str | None = None
    """A UUID prefix used to identify the file to be uploaded. This field will have
    a new, unique value every time a new UploadDestination is retrieved."""

    def fill_from_dict(
        self, synapse_response: dict[str, Any]
    ) -> "ExternalObjectStoreUploadDestination":
        """Converts a response from the REST API into this dataclass.

        Arguments:
            synapse_response: The response from the REST API.

        Returns:
            The ExternalObjectStoreUploadDestination object.
        """
        super().fill_from_dict(synapse_response)
        self.bucket = synapse_response.get("bucket", None)
        self.endpoint_url = synapse_response.get("endpointUrl", None)
        self.key_prefix_uuid = synapse_response.get("keyPrefixUUID", None)
        return self


_CONCRETE_TYPE_TO_CLASS: dict[str, type[UploadDestination]] = {
    SYNAPSE_S3_UPLOAD_DESTINATION: S3UploadDestination,
    EXTERNAL_S3_UPLOAD_DESTINATION: ExternalS3UploadDestination,
    EXTERNAL_GCP_UPLOAD_DESTINATION: ExternalGoogleCloudUploadDestination,
    EXTERNAL_UPLOAD_DESTINATION: ExternalUploadDestination,
    EXTERNAL_OBJECT_STORE_UPLOAD_DESTINATION: ExternalObjectStoreUploadDestination,
}


def _upload_destination_from_dict(
    synapse_response: dict[str, Any],
) -> UploadDestination:
    """Build the upload destination model that matches the response's concreteType.

    Arguments:
        synapse_response: An UploadDestination response from the REST API.

    Returns:
        An instance of the matching UploadDestination subclass, or of
        UploadDestination itself when the concreteType is unknown.
    """
    destination_class = _CONCRETE_TYPE_TO_CLASS.get(
        synapse_response.get("concreteType"), UploadDestination
    )
    return destination_class().fill_from_dict(synapse_response)
