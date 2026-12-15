"""Unit tests for the storage location check on moves."""

from unittest.mock import AsyncMock, patch

import pytest

from synapseclient import Synapse
from synapseclient.core.constants.concrete_types import (
    FILE_ENTITY,
    FOLDER_ENTITY,
    RECORD_SET_ENTITY,
)
from synapseclient.models import File, FileHandle, Folder, RecordSet
from synapseclient.models.services.storage_location_check import (
    ensure_same_storage_location,
    get_data_storage_location_id,
)

SYN_123 = "syn123"
OLD_PARENT_ID = "syn100"
NEW_PARENT_ID = "syn200"
ETAG = "etag_value"
FOLDER_NAME = "example_folder"
CHECK_PATCH = (
    "synapseclient.models.services.storage_location_check.get_upload_destination"
)


def _destination(storage_location_id: int) -> dict[str, int | str]:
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

    def _stored_entity(self, parent_id: str) -> dict[str, int | str]:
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


class TestFolderCopyStorageLocationCheck:
    """Tests for the storage location check in Folder.copy_async."""

    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn: Synapse) -> None:
        self.syn = syn

    @pytest.mark.parametrize(
        "destination_id, should_raise",
        [(1, False), (12345, True)],
        ids=["same_location_copies", "different_location_raises"],
    )
    async def test_copy(self, destination_id, should_raise) -> None:
        # GIVEN a folder in storage location 1
        folder = Folder(id=SYN_123)
        copied_folder = Folder(id="syn456")

        # WHEN I copy it
        with (
            patch.object(
                Folder,
                "get_upload_destination_async",
                new_callable=AsyncMock,
                return_value=_destination(1),
            ),
            patch(
                CHECK_PATCH,
                new_callable=AsyncMock,
                return_value=_destination(destination_id),
            ),
            patch("synapseutils.copy", return_value={SYN_123: "syn456"}) as mocked_copy,
            patch.object(
                Folder, "get_async", new_callable=AsyncMock, return_value=copied_folder
            ),
            patch.object(
                Folder,
                "sync_from_synapse_async",
                new_callable=AsyncMock,
                return_value=copied_folder,
            ),
        ):
            if should_raise:
                # THEN a mismatch raises before anything is copied
                with pytest.raises(ValueError, match="Cannot copy folder"):
                    await folder.copy_async(
                        parent_id=NEW_PARENT_ID, synapse_client=self.syn
                    )
                mocked_copy.assert_not_called()
            else:
                # THEN a match copies the folder
                result = await folder.copy_async(
                    parent_id=NEW_PARENT_ID, synapse_client=self.syn
                )
                mocked_copy.assert_called_once()
                assert result.id == "syn456"

    async def test_copy_without_files_skips_check(self) -> None:
        # GIVEN a folder copy that excludes files
        folder = Folder(id=SYN_123)
        copied_folder = Folder(id="syn456")

        # WHEN I copy it
        with (
            patch.object(
                Folder, "get_upload_destination_async", new_callable=AsyncMock
            ) as mocked_current,
            patch(CHECK_PATCH, new_callable=AsyncMock) as mocked_destination,
            patch("synapseutils.copy", return_value={SYN_123: "syn456"}) as mocked_copy,
            patch.object(
                Folder, "get_async", new_callable=AsyncMock, return_value=copied_folder
            ),
            patch.object(
                Folder,
                "sync_from_synapse_async",
                new_callable=AsyncMock,
                return_value=copied_folder,
            ),
        ):
            await folder.copy_async(
                parent_id=NEW_PARENT_ID,
                exclude_types=["file"],
                synapse_client=self.syn,
            )

        # THEN no storage location is looked up, and the folder is copied
        mocked_current.assert_not_awaited()
        mocked_destination.assert_not_awaited()
        mocked_copy.assert_called_once()


FILE_HANDLE_ID = "123456"
DATA_LOOKUP_PATCH = (
    "synapseclient.models.services.storage_location_check."
    "get_file_handle_for_download_async"
)


class TestGetDataStorageLocationId:
    """Tests for get_data_storage_location_id."""

    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn: Synapse) -> None:
        self.syn = syn

    async def test_uses_loaded_file_handle(self) -> None:
        # GIVEN a file whose file handle is loaded and matches its data file handle
        file = File(
            id=SYN_123,
            data_file_handle_id=FILE_HANDLE_ID,
            file_handle=FileHandle(id=FILE_HANDLE_ID, storage_location_id=1),
        )

        # WHEN I get the storage location of its data
        with patch(DATA_LOOKUP_PATCH, new_callable=AsyncMock) as mocked_lookup:
            result = await get_data_storage_location_id(file, synapse_client=self.syn)

        # THEN the loaded file handle is used without calling Synapse
        assert result == 1
        mocked_lookup.assert_not_awaited()

    @pytest.mark.parametrize(
        "file_handle",
        [None, FileHandle(id="654321", storage_location_id=1)],
        ids=["not_loaded", "stale"],
    )
    async def test_fetches_file_handle(self, file_handle) -> None:
        # GIVEN a file whose file handle isn't loaded, or is for another version
        file = File(
            id=SYN_123, data_file_handle_id=FILE_HANDLE_ID, file_handle=file_handle
        )

        # WHEN I get the storage location of its data
        with patch(
            DATA_LOOKUP_PATCH,
            new_callable=AsyncMock,
            return_value={"fileHandle": {"id": FILE_HANDLE_ID, "storageLocationId": 5}},
        ) as mocked_lookup:
            result = await get_data_storage_location_id(file, synapse_client=self.syn)

        # THEN the file handle is retrieved from Synapse
        assert result == 5
        mocked_lookup.assert_awaited_once_with(
            file_handle_id=FILE_HANDLE_ID,
            synapse_id=SYN_123,
            entity_type="FileEntity",
            synapse_client=self.syn,
        )

    async def test_no_data_file_handle_returns_none(self) -> None:
        # GIVEN a file without a data file handle
        file = File(id=SYN_123)

        # WHEN I get the storage location of its data
        with patch(DATA_LOOKUP_PATCH, new_callable=AsyncMock) as mocked_lookup:
            result = await get_data_storage_location_id(file, synapse_client=self.syn)

        # THEN there is no storage location and Synapse isn't called
        assert result is None
        mocked_lookup.assert_not_awaited()


class TestFileAndRecordSetMoveStorageLocationCheck:
    """Tests for the storage location check in File and RecordSet store_async."""

    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn: Synapse) -> None:
        self.syn = syn

    def _retrieved(self, entity_class):
        """An entity as it looks after `get`, under OLD_PARENT_ID, with its data in
        storage location 1."""
        entity = entity_class(
            id=SYN_123,
            name="example",
            parent_id=OLD_PARENT_ID,
            etag=ETAG,
            data_file_handle_id=FILE_HANDLE_ID,
            file_handle=FileHandle(id=FILE_HANDLE_ID, storage_location_id=1),
        )
        entity._set_last_persistent_instance()
        return entity

    def _stored_entity(self, entity_class, parent_id: str) -> dict[str, int | str]:
        concrete_type = FILE_ENTITY if entity_class is File else RECORD_SET_ENTITY
        return {
            "id": SYN_123,
            "name": "example",
            "parentId": parent_id,
            "etag": ETAG,
            "dataFileHandleId": FILE_HANDLE_ID,
            "concreteType": concrete_type,
        }

    @pytest.mark.parametrize(
        "entity_class, module",
        [(File, "file"), (RecordSet, "recordset")],
        ids=["file", "record_set"],
    )
    @pytest.mark.parametrize(
        "destination_id, should_raise",
        [(1, False), (12345, True)],
        ids=["same_location_moves", "different_location_raises"],
    )
    async def test_move_after_get(
        self, entity_class, module, destination_id, should_raise
    ) -> None:
        # GIVEN a retrieved entity whose parent is changed
        entity = self._retrieved(entity_class)
        entity.parent_id = NEW_PARENT_ID

        # WHEN I store it
        with (
            patch(
                CHECK_PATCH,
                new_callable=AsyncMock,
                return_value=_destination(destination_id),
            ),
            patch(
                f"synapseclient.models.{module}.store_entity",
                new_callable=AsyncMock,
                return_value=self._stored_entity(entity_class, NEW_PARENT_ID),
            ) as mocked_store,
            patch(
                f"synapseclient.models.{module}.store_entity_components",
                new_callable=AsyncMock,
                return_value=False,
            ),
        ):
            if should_raise:
                # THEN a mismatch raises before the entity is updated
                with pytest.raises(ValueError, match="Cannot move"):
                    await entity.store_async(synapse_client=self.syn)
                mocked_store.assert_not_awaited()
            else:
                # THEN a match moves the entity
                result = await entity.store_async(synapse_client=self.syn)
                mocked_store.assert_awaited_once()
                assert result.parent_id == NEW_PARENT_ID

    @pytest.mark.parametrize(
        "entity_class, module",
        [(File, "file"), (RecordSet, "recordset")],
        ids=["file", "record_set"],
    )
    async def test_no_parent_change_skips_check(self, entity_class, module) -> None:
        # GIVEN a retrieved entity with only its description changed
        entity = self._retrieved(entity_class)
        entity.description = "new description"

        # WHEN I store it
        with (
            patch(CHECK_PATCH, new_callable=AsyncMock) as mocked_destination,
            patch(
                f"synapseclient.models.{module}.store_entity",
                new_callable=AsyncMock,
                return_value=self._stored_entity(entity_class, OLD_PARENT_ID),
            ) as mocked_store,
            patch(
                f"synapseclient.models.{module}.store_entity_components",
                new_callable=AsyncMock,
                return_value=False,
            ),
        ):
            await entity.store_async(synapse_client=self.syn)

        # THEN the destination isn't looked up
        mocked_destination.assert_not_awaited()
        mocked_store.assert_awaited_once()


class TestFileCopyStorageLocationCheck:
    """Tests for the storage location check in File.copy_async."""

    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn: Synapse) -> None:
        self.syn = syn

    def _loaded_file(self) -> File:
        """A file as it looks after `get`, with its data in storage location 1."""
        return File(
            id=SYN_123,
            data_file_handle_id=FILE_HANDLE_ID,
            file_handle=FileHandle(id=FILE_HANDLE_ID, storage_location_id=1),
        )

    @pytest.mark.parametrize(
        "destination_id, should_raise",
        [(1, False), (12345, True)],
        ids=["same_location_copies", "different_location_raises"],
    )
    async def test_copy(self, destination_id, should_raise) -> None:
        # GIVEN a retrieved file with its data in storage location 1
        file = self._loaded_file()
        copied_file = File(id="syn456")

        # WHEN I copy it
        with (
            patch(
                CHECK_PATCH,
                new_callable=AsyncMock,
                return_value=_destination(destination_id),
            ),
            patch(
                "synapseutils.copy_functions.copy",
                return_value={SYN_123: "syn456"},
            ) as mocked_copy,
            patch.object(
                File, "get_async", new_callable=AsyncMock, return_value=copied_file
            ),
        ):
            if should_raise:
                # THEN a mismatch raises before anything is copied
                with pytest.raises(ValueError, match="Cannot copy file"):
                    await file.copy_async(
                        parent_id=NEW_PARENT_ID, synapse_client=self.syn
                    )
                mocked_copy.assert_not_called()
            else:
                # THEN a match copies the file
                result = await file.copy_async(
                    parent_id=NEW_PARENT_ID, synapse_client=self.syn
                )
                mocked_copy.assert_called_once()
                assert result.id == "syn456"

    async def test_copy_retrieves_file_with_only_an_id(self) -> None:
        # GIVEN a file with only its ID set
        file = File(id=SYN_123, version_number=2)
        copied_file = File(id="syn456")

        # WHEN I copy it, and its data is in a different storage location
        with (
            patch.object(
                File,
                "get_async",
                new_callable=AsyncMock,
                side_effect=[self._loaded_file(), copied_file],
            ) as mocked_get,
            patch(
                CHECK_PATCH,
                new_callable=AsyncMock,
                return_value=_destination(12345),
            ),
            patch("synapseutils.copy_functions.copy") as mocked_copy,
        ):
            # THEN the file is retrieved to find its data, and the copy raises
            with pytest.raises(ValueError, match="Cannot copy file"):
                await file.copy_async(parent_id=NEW_PARENT_ID, synapse_client=self.syn)

        mocked_get.assert_awaited_once_with(synapse_client=self.syn)
        mocked_copy.assert_not_called()

    async def test_copy_external_url_file_skips_check(self) -> None:
        # GIVEN a file whose data has no storage location, such as an external URL
        file = File(
            id=SYN_123,
            data_file_handle_id=FILE_HANDLE_ID,
            file_handle=FileHandle(id=FILE_HANDLE_ID, storage_location_id=None),
        )
        copied_file = File(id="syn456")

        # WHEN I copy it
        with (
            patch(CHECK_PATCH, new_callable=AsyncMock) as mocked_destination,
            patch(
                "synapseutils.copy_functions.copy",
                return_value={SYN_123: "syn456"},
            ) as mocked_copy,
            patch.object(
                File, "get_async", new_callable=AsyncMock, return_value=copied_file
            ),
        ):
            await file.copy_async(parent_id=NEW_PARENT_ID, synapse_client=self.syn)

        # THEN the destination isn't looked up, and the file is copied
        mocked_destination.assert_not_awaited()
        mocked_copy.assert_called_once()
