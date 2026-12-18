"""Unit tests for UploadDestinationMixin.get_upload_destination_async."""

from unittest.mock import AsyncMock, patch

import pytest

from synapseclient import Synapse
from synapseclient.models import File, Folder, Project, RecordSet

SYN_123 = "syn123"
PATCH_TARGET = "synapseclient.models.mixins.upload_destination.get_upload_destination"
UPLOAD_DESTINATION = {
    "concreteType": "org.sagebionetworks.repo.model.file.S3UploadDestination",
    "storageLocationId": 12345,
    "uploadType": "S3",
}
ENTITY_CLASSES = [File, Folder, Project, RecordSet]


class TestGetUploadDestination:
    """Tests for get_upload_destination_async on every entity that has it."""

    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn: Synapse) -> None:
        self.syn = syn

    @pytest.mark.parametrize("entity_class", ENTITY_CLASSES)
    async def test_returns_upload_destination(self, entity_class) -> None:
        # GIVEN an entity with an id
        entity = entity_class(id=SYN_123)

        # WHEN I get its upload destination
        with patch(
            PATCH_TARGET, new_callable=AsyncMock, return_value=UPLOAD_DESTINATION
        ) as mocked_get:
            result = await entity.get_upload_destination_async(synapse_client=self.syn)

        # THEN the REST response is returned unchanged
        assert result == UPLOAD_DESTINATION
        mocked_get.assert_awaited_once_with(entity_id=SYN_123, synapse_client=self.syn)

    @pytest.mark.parametrize("entity_class", ENTITY_CLASSES)
    async def test_raises_when_no_id(self, entity_class) -> None:
        # GIVEN an entity without an id
        entity = entity_class()

        # WHEN I get its upload destination
        with patch(PATCH_TARGET, new_callable=AsyncMock) as mocked_get:
            # THEN a ValueError is raised before any API call
            with pytest.raises(ValueError, match="The entity must have an id set."):
                await entity.get_upload_destination_async(synapse_client=self.syn)

        mocked_get.assert_not_awaited()
