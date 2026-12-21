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
    """The current size and limits of a project's storage location.

    Represents
    <https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/limits/ProjectStorageLocationUsage.html>.

    Attributes:
        storage_location_id: The ID of the storage location.
        sum_file_bytes: The total size, in bytes, of the files in the project that
            are stored in this storage location.
        max_allowed_file_bytes: The most bytes the project may store in this
            storage location. `None` means there is no limit.
        is_over_limit: Whether the project stores more than
            `max_allowed_file_bytes` in this storage location. While it does, new
            uploads to the storage location are blocked.
    """

    storage_location_id: int | None = None
    """The ID of the storage location."""

    sum_file_bytes: int | None = None
    """The total size, in bytes, of the files in the project that are stored in
    this storage location."""

    max_allowed_file_bytes: int | None = None
    """The most bytes the project may store in this storage location. `None` means
    there is no limit."""

    is_over_limit: bool | None = None
    """Whether the project stores more than `max_allowed_file_bytes` in this storage
    location. While it does, new uploads to the storage location are blocked."""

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
    """Where a new upload to an entity's location is stored.

    Represents
    <https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/file/UploadDestination.html>.
    `get_upload_destination` on a File, RecordSet, Folder, or Project returns the
    subclass that matches the destination's type:

    - [S3UploadDestination][synapseclient.models.S3UploadDestination]: the default
      Synapse storage.
    - [ExternalS3UploadDestination][synapseclient.models.ExternalS3UploadDestination]:
      an S3 bucket connected to Synapse.
    - [ExternalGoogleCloudUploadDestination][synapseclient.models.ExternalGoogleCloudUploadDestination]:
      a Google Cloud Storage bucket connected to Synapse.
    - [ExternalUploadDestination][synapseclient.models.ExternalUploadDestination]:
      an SFTP or HTTPS server.
    - [ExternalObjectStoreUploadDestination][synapseclient.models.ExternalObjectStoreUploadDestination]:
      an S3-compatible bucket not managed by Synapse.

    A destination of a type this client doesn't know is returned as an
    `UploadDestination`, with only these common attributes.

    Attributes:
        concrete_type: The REST API type of the destination, for example
            `org.sagebionetworks.repo.model.file.S3UploadDestination`.
        storage_location_id: The ID of the storage location that new uploads go to.
            The default Synapse storage is `1`.
        upload_type: How files are uploaded to the destination.
        banner: The text to show the user when an upload starts.
        destination_project_id: The ID of the project that the file is uploaded to.
        project_storage_location_usage: The current size and limits of the
            project's storage location.

    Example: Check where a folder uploads to
        &nbsp;
        Print the storage location ID, and the bucket when the destination is an
        external S3 bucket.
        ```python
        import synapseclient
        from synapseclient.models import ExternalS3UploadDestination, Folder

        syn = synapseclient.login()

        destination = Folder(id="syn123").get_upload_destination()
        print(destination.storage_location_id)
        if isinstance(destination, ExternalS3UploadDestination):
            print(destination.bucket)
        ```
    """

    _ENUM_FIELDS = {"upload_type": UploadType}

    concrete_type: str | None = None
    """The REST API type of the destination, for example
    `org.sagebionetworks.repo.model.file.S3UploadDestination`."""

    storage_location_id: int | None = None
    """The ID of the storage location that new uploads go to. The default Synapse
    storage is `1`."""

    upload_type: UploadType | None = None
    """How files are uploaded to the destination."""

    banner: str | None = None
    """The text to show the user when an upload starts."""

    destination_project_id: str | None = None
    """The ID of the project that the file is uploaded to."""

    project_storage_location_usage: ProjectStorageLocationUsage | None = None
    """The current size and limits of the project's storage location."""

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
    """An upload destination in the default Synapse storage.

    Represents
    <https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/file/S3UploadDestination.html>.
    Has the attributes of [UploadDestination][synapseclient.models.UploadDestination],
    and these:

    Attributes:
        base_key: The prefix, or folder, in the bucket that files are stored under.
        sts_enabled: Whether STS (AWS Security Token Service) is enabled on the
            storage location.
    """

    base_key: str | None = None
    """The prefix, or folder, in the bucket that files are stored under."""

    sts_enabled: bool | None = None
    """Whether STS (AWS Security Token Service) is enabled on the storage location."""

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
    """An upload destination in an S3 bucket connected to Synapse.

    Represents
    <https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/file/ExternalS3UploadDestination.html>.
    Has the attributes of [UploadDestination][synapseclient.models.UploadDestination],
    and these:

    Attributes:
        bucket: The name of the S3 bucket.
        base_key: The prefix, or folder, in the bucket that files are stored under.
        sts_enabled: Whether STS (AWS Security Token Service) is enabled on the
            storage location.
        endpoint_url: The URL of the S3 endpoint.
    """

    bucket: str | None = None
    """The name of the S3 bucket."""

    base_key: str | None = None
    """The prefix, or folder, in the bucket that files are stored under."""

    sts_enabled: bool | None = None
    """Whether STS (AWS Security Token Service) is enabled on the storage location."""

    endpoint_url: str | None = None
    """The URL of the S3 endpoint."""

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
    """An upload destination in a Google Cloud Storage bucket connected to Synapse.

    Represents
    <https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/file/ExternalGoogleCloudUploadDestination.html>.
    Has the attributes of [UploadDestination][synapseclient.models.UploadDestination],
    and these:

    Attributes:
        bucket: The name of the Google Cloud Storage bucket.
        base_key: The prefix, or folder, in the bucket that files are stored under.
    """

    bucket: str | None = None
    """The name of the Google Cloud Storage bucket."""

    base_key: str | None = None
    """The prefix, or folder, in the bucket that files are stored under."""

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
    """An upload destination on an SFTP or HTTPS server.

    Represents
    <https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/file/ExternalUploadDestination.html>.
    Has the attributes of [UploadDestination][synapseclient.models.UploadDestination],
    and these:

    Attributes:
        url: The URL to upload the file to.
    """

    url: str | None = None
    """The URL to upload the file to."""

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
    """An upload destination in an S3-compatible bucket not managed by Synapse.

    Represents
    <https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/file/ExternalObjectStoreUploadDestination.html>.
    Has the attributes of [UploadDestination][synapseclient.models.UploadDestination],
    and these:

    Attributes:
        bucket: The name of the bucket.
        endpoint_url: The URL of the S3-compatible endpoint.
        key_prefix_uuid: A UUID to use as the start of the file's key in the
            bucket. Synapse generates a new one each time it returns an upload
            destination.
    """

    bucket: str | None = None
    """The name of the bucket."""

    endpoint_url: str | None = None
    """The URL of the S3-compatible endpoint."""

    key_prefix_uuid: str | None = None
    """A UUID to use as the start of the file's key in the bucket. Synapse generates
    a new one each time it returns an upload destination."""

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
