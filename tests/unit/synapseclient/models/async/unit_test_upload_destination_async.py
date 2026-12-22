"""Unit tests for the UploadDestination models and UploadType."""

from unittest.mock import MagicMock, patch

import pytest

from synapseclient.core.constants.concrete_types import (
    EXTERNAL_GCP_UPLOAD_DESTINATION,
    EXTERNAL_OBJECT_STORE_UPLOAD_DESTINATION,
    EXTERNAL_S3_UPLOAD_DESTINATION,
    EXTERNAL_UPLOAD_DESTINATION,
    SYNAPSE_S3_UPLOAD_DESTINATION,
)
from synapseclient.models import (
    ExternalGoogleCloudUploadDestination,
    ExternalObjectStoreUploadDestination,
    ExternalS3UploadDestination,
    ExternalUploadDestination,
    ProjectStorageLocationUsage,
    S3UploadDestination,
    StorageLocation,
    UploadDestination,
    UploadType,
)
from synapseclient.models.upload_destination import _upload_destination_from_dict

UPLOAD_DESTINATION = {
    "concreteType": SYNAPSE_S3_UPLOAD_DESTINATION,
    "storageLocationId": 12345,
    "uploadType": "S3",
}
COMMON_FIELDS = {
    "storageLocationId": 12345,
    "banner": "Uploading to the lab bucket",
    "destinationProjectId": "syn999",
}


class TestUploadDestinationFromDict:
    """Tests for building UploadDestination models from REST responses."""

    @pytest.mark.parametrize(
        "concrete_type, upload_type, type_fields, expected_class, expected_fields",
        [
            (
                SYNAPSE_S3_UPLOAD_DESTINATION,
                "S3",
                {"baseKey": "base", "stsEnabled": True},
                S3UploadDestination,
                {"base_key": "base", "sts_enabled": True},
            ),
            (
                EXTERNAL_S3_UPLOAD_DESTINATION,
                "S3",
                {
                    "bucket": "lab-bucket",
                    "baseKey": "base",
                    "stsEnabled": False,
                    "endpointUrl": "https://s3.amazonaws.com",
                },
                ExternalS3UploadDestination,
                {
                    "bucket": "lab-bucket",
                    "base_key": "base",
                    "sts_enabled": False,
                    "endpoint_url": "https://s3.amazonaws.com",
                },
            ),
            (
                EXTERNAL_GCP_UPLOAD_DESTINATION,
                "GOOGLECLOUDSTORAGE",
                {"bucket": "gcs-bucket", "baseKey": "base"},
                ExternalGoogleCloudUploadDestination,
                {"bucket": "gcs-bucket", "base_key": "base"},
            ),
            (
                EXTERNAL_UPLOAD_DESTINATION,
                "SFTP",
                {"url": "sftp://example.org/data"},
                ExternalUploadDestination,
                {"url": "sftp://example.org/data"},
            ),
            (
                EXTERNAL_OBJECT_STORE_UPLOAD_DESTINATION,
                "S3",
                {
                    "bucket": "object-bucket",
                    "endpointUrl": "https://object.example.org",
                    "keyPrefixUUID": "1234-abcd",
                },
                ExternalObjectStoreUploadDestination,
                {
                    "bucket": "object-bucket",
                    "endpoint_url": "https://object.example.org",
                    "key_prefix_uuid": "1234-abcd",
                },
            ),
        ],
        ids=["s3", "external_s3", "google_cloud", "external", "object_store"],
    )
    async def test_builds_model_for_concrete_type(
        self, concrete_type, upload_type, type_fields, expected_class, expected_fields
    ) -> None:
        # GIVEN an UploadDestination REST response of one concrete type
        response = {
            "concreteType": concrete_type,
            "uploadType": upload_type,
            **COMMON_FIELDS,
            **type_fields,
        }

        # WHEN I build the model
        destination = _upload_destination_from_dict(response)

        # THEN it is the matching class, with the common and type-specific fields
        assert type(destination) is expected_class
        assert destination.concrete_type == concrete_type
        assert destination.storage_location_id == 12345
        assert destination.upload_type is UploadType(upload_type)
        assert destination.banner == "Uploading to the lab bucket"
        assert destination.destination_project_id == "syn999"
        assert destination.project_storage_location_usage is None
        for field_name, value in expected_fields.items():
            assert getattr(destination, field_name) == value

    async def test_unknown_concrete_type_builds_base_model(self) -> None:
        # GIVEN a response with a concrete type this client doesn't know
        response = {
            "concreteType": "org.sagebionetworks.repo.model.file.NewUploadDestination",
            "uploadType": "S3",
            "bucket": "ignored",
            **COMMON_FIELDS,
        }

        # WHEN I build the model
        destination = _upload_destination_from_dict(response)

        # THEN it is the base class, with the common fields filled
        assert type(destination) is UploadDestination
        assert destination.storage_location_id == 12345
        assert destination.upload_type is UploadType.S3
        assert not hasattr(destination, "bucket")

    async def test_builds_project_storage_location_usage(self) -> None:
        # GIVEN a response that includes the project's storage location usage
        response = {
            **UPLOAD_DESTINATION,
            "projectStorageLocationUsage": {
                "storageLocationId": 12345,
                "sumFileBytes": 2048,
                "maxAllowedFileBytes": 4096,
                "isOverLimit": False,
            },
        }

        # WHEN I build the model
        destination = _upload_destination_from_dict(response)

        # THEN the usage is a ProjectStorageLocationUsage model
        assert destination.project_storage_location_usage == (
            ProjectStorageLocationUsage(
                storage_location_id=12345,
                sum_file_bytes=2048,
                max_allowed_file_bytes=4096,
                is_over_limit=False,
            )
        )

    async def test_unknown_upload_type_is_kept(self) -> None:
        # GIVEN a response with an upload type this client doesn't list
        response = {**UPLOAD_DESTINATION, "uploadType": "NEW_UPLOAD_TYPE"}

        # WHEN I build the model
        destination = _upload_destination_from_dict(response)

        # THEN the upload type is kept as an UploadType, instead of raising
        assert isinstance(destination.upload_type, UploadType)
        assert destination.upload_type == "NEW_UPLOAD_TYPE"
        assert destination.upload_type.value == "NEW_UPLOAD_TYPE"
        assert destination.storage_location_id == 12345

    async def test_missing_fields_are_none(self) -> None:
        # GIVEN a response with only the concrete type
        response = {"concreteType": EXTERNAL_S3_UPLOAD_DESTINATION}

        # WHEN I build the model
        destination = _upload_destination_from_dict(response)

        # THEN every other field is None
        assert destination == ExternalS3UploadDestination(
            concrete_type=EXTERNAL_S3_UPLOAD_DESTINATION
        )
        assert destination.storage_location_id is None
        assert destination.upload_type is None
        assert destination.bucket is None


class TestUploadType:
    """Tests for UploadType, which UploadDestination and StorageLocation share."""

    async def test_unknown_value_is_kept(self) -> None:
        # WHEN I look up an upload type that isn't listed, twice
        first = UploadType("NEW_UPLOAD_TYPE")
        second = UploadType("NEW_UPLOAD_TYPE")

        # THEN it is kept as an UploadType, and both lookups give the same member
        assert isinstance(first, UploadType)
        assert first == "NEW_UPLOAD_TYPE"
        assert first is second

        # AND the listed values still give their members
        assert UploadType("S3") is UploadType.S3

    async def test_storage_location_with_unknown_upload_type_logs_warning(
        self,
    ) -> None:
        # GIVEN a storage location response with an upload type this client
        # doesn't list
        response = {
            "storageLocationId": 99999,
            "concreteType": "org.sagebionetworks.repo.model.project.S3StorageLocationSetting",
            "uploadType": "NEW_UPLOAD_TYPE",
        }
        mock_client = MagicMock()

        # WHEN I fill a StorageLocation from it
        with patch(
            "synapseclient.models.storage_location.Synapse.get_client",
            return_value=mock_client,
        ):
            storage = StorageLocation().fill_from_dict(response)

        # THEN it doesn't raise: the upload type is kept, and the unrecognized
        # pair is logged
        assert storage.upload_type == "NEW_UPLOAD_TYPE"
        assert storage.storage_location_id == 99999
        assert storage.storage_type is None
        mock_client.logger.warning.assert_called_once_with(
            "Unrecognized concreteType/uploadType pair "
            "(org.sagebionetworks.repo.model.project.S3StorageLocationSetting, "
            "NEW_UPLOAD_TYPE); "
            "storage_type will not be set and type-specific fields will be empty."
        )
