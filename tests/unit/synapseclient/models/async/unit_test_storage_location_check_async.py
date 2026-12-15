"""Unit tests for the storage location check on moves."""

from unittest.mock import AsyncMock, patch

import pytest

from synapseclient import Synapse
from synapseclient.core.constants.concrete_types import FOLDER_ENTITY
from synapseclient.models import Folder
from synapseclient.models.services.storage_location_check import (
    ensure_same_storage_location,
)

SYN_123 = "syn123"
OLD_PARENT_ID = "syn100"
NEW_PARENT_ID = "syn200"
ETAG = "etag_value"
FOLDER_NAME = "example_folder"
CHECK_PATCH = (
    "synapseclient.models.services.storage_location_check.get_upload_destination"
)


def _destination(storage_location_id: int) -> dict:
    return {"storageLocationId": storage_location_id, "uploadType": "S3"}


class TestEnsureSameStorageLocation:
    """Tests for ensure_same_storage_location."""

    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn: Synapse) -> None:
        self.syn = syn

    @pytest.mark.parametrize(
        "current, destination",
        [(1, 1), ("12345", 12345)],
        ids=["same_int", "str_and_int"],
    )
    async def test_same_storage_location_passes(self, current, destination) -> None:
        # GIVEN a destination that uses the same storage location
        with patch(
            CHECK_PATCH,
            new_callable=AsyncMock,
            return_value=_destination(destination),
        ) as mocked_get:
            # WHEN I check
            await ensure_same_storage_location(
                entity_type="folder",
                entity_id=SYN_123,
                current_storage_location_id=current,
                destination_id=NEW_PARENT_ID,
                synapse_client=self.syn,
            )

        # THEN no error is raised and the destination was looked up
        mocked_get.assert_awaited_once_with(
            entity_id=NEW_PARENT_ID, synapse_client=self.syn
        )

    async def test_different_storage_location_raises(self) -> None:
        # GIVEN a destination that uses a different storage location
        with patch(
            CHECK_PATCH, new_callable=AsyncMock, return_value=_destination(12345)
        ):
            # WHEN I check
            # THEN an error names both storage locations and points to migration
            with pytest.raises(ValueError) as error:
                await ensure_same_storage_location(
                    entity_type="folder",
                    entity_id=SYN_123,
                    current_storage_location_id=1,
                    destination_id=NEW_PARENT_ID,
                    operation="move",
                    synapse_client=self.syn,
                )

        message = str(error.value)
        assert f"Cannot move folder {SYN_123} to {NEW_PARENT_ID}" in message
        assert "storage location 1" in message
        assert "storage location 12345" in message
        assert "'Move, copy, or migrate files' under Further Reading" in message

    async def test_no_current_storage_location_skips_check(self) -> None:
        # GIVEN an entity without a storage location, such as an external URL file
        with patch(CHECK_PATCH, new_callable=AsyncMock) as mocked_get:
            # WHEN I check
            await ensure_same_storage_location(
                entity_type="file",
                entity_id=SYN_123,
                current_storage_location_id=None,
                destination_id=NEW_PARENT_ID,
                synapse_client=self.syn,
            )

        # THEN the destination isn't looked up
        mocked_get.assert_not_awaited()


class TestFolderMoveStorageLocationCheck:
    """Tests for the storage location check in Folder.store_async."""

    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn: Synapse) -> None:
        self.syn = syn

    def _retrieved_folder(self) -> Folder:
        """A folder as it looks after `get`, under OLD_PARENT_ID."""
        folder = Folder(
            id=SYN_123, name=FOLDER_NAME, parent_id=OLD_PARENT_ID, etag=ETAG
        )
        folder._set_last_persistent_instance()
        return folder

    def _stored_entity(self, parent_id: str) -> dict:
        return {
            "id": SYN_123,
            "name": FOLDER_NAME,
            "parentId": parent_id,
            "etag": ETAG,
            "concreteType": FOLDER_ENTITY,
        }

    @pytest.mark.parametrize(
        "current_id, destination_id, should_raise",
        [(1, 1, False), (1, 12345, True)],
        ids=["same_location_moves", "different_location_raises"],
    )
    async def test_move_after_get(
        self, current_id, destination_id, should_raise
    ) -> None:
        # GIVEN a retrieved folder whose parent is changed
        folder = self._retrieved_folder()
        folder.parent_id = NEW_PARENT_ID

        # WHEN I store it
        with (
            patch.object(
                Folder,
                "get_upload_destination_async",
                new_callable=AsyncMock,
                return_value=_destination(current_id),
            ),
            patch(
                CHECK_PATCH,
                new_callable=AsyncMock,
                return_value=_destination(destination_id),
            ),
            patch(
                "synapseclient.models.folder.store_entity",
                new_callable=AsyncMock,
                return_value=self._stored_entity(NEW_PARENT_ID),
            ) as mocked_store,
            patch(
                "synapseclient.models.folder.store_entity_components",
                new_callable=AsyncMock,
                return_value=False,
            ),
        ):
            if should_raise:
                # THEN a mismatch raises before the folder is updated
                with pytest.raises(ValueError, match="Cannot move folder"):
                    await folder.store_async(synapse_client=self.syn)
                mocked_store.assert_not_awaited()
            else:
                # THEN a match moves the folder
                result = await folder.store_async(synapse_client=self.syn)
                mocked_store.assert_awaited_once()
                assert result.parent_id == NEW_PARENT_ID

    async def test_no_parent_change_skips_check(self) -> None:
        # GIVEN a retrieved folder with only its description changed
        folder = self._retrieved_folder()
        folder.description = "new description"

        # WHEN I store it
        with (
            patch.object(
                Folder, "get_upload_destination_async", new_callable=AsyncMock
            ) as mocked_current,
            patch(CHECK_PATCH, new_callable=AsyncMock) as mocked_destination,
            patch(
                "synapseclient.models.folder.store_entity",
                new_callable=AsyncMock,
                return_value=self._stored_entity(OLD_PARENT_ID),
            ) as mocked_store,
            patch(
                "synapseclient.models.folder.store_entity_components",
                new_callable=AsyncMock,
                return_value=False,
            ),
        ):
            await folder.store_async(synapse_client=self.syn)

        # THEN neither upload destination is looked up
        mocked_current.assert_not_awaited()
        mocked_destination.assert_not_awaited()
        mocked_store.assert_awaited_once()

    async def test_move_without_get_is_detected(self) -> None:
        # GIVEN a folder that wasn't retrieved first, given only an ID and new parent
        folder = Folder(id=SYN_123, parent_id=NEW_PARENT_ID)
        existing = Folder(
            id=SYN_123, name=FOLDER_NAME, parent_id=OLD_PARENT_ID, etag=ETAG
        )

        # WHEN I store it, and the existing folder is in a different storage location
        with (
            patch(
                "synapseclient.models.folder.get_id",
                new_callable=AsyncMock,
                return_value=SYN_123,
            ),
            patch.object(
                Folder, "get_async", new_callable=AsyncMock, return_value=existing
            ),
            patch.object(
                Folder,
                "get_upload_destination_async",
                new_callable=AsyncMock,
                return_value=_destination(1),
            ),
            patch(
                CHECK_PATCH,
                new_callable=AsyncMock,
                return_value=_destination(12345),
            ),
            patch(
                "synapseclient.models.folder.store_entity",
                new_callable=AsyncMock,
            ) as mocked_store,
        ):
            # THEN the move is detected from the existing folder and raises
            with pytest.raises(ValueError, match="Cannot move folder"):
                await folder.store_async(synapse_client=self.syn)

        mocked_store.assert_not_awaited()
