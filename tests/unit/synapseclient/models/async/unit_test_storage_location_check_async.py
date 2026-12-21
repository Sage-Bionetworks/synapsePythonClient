"""Unit tests for the storage location checks on moves and copies."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from synapseclient import Synapse
from synapseclient.api.entity_services import EntityHeader
from synapseclient.core.constants.concrete_types import (
    FILE_ENTITY,
    FOLDER_ENTITY,
    LINK_ENTITY,
    PROJECT_ENTITY,
    RECORD_SET_ENTITY,
    TABLE_ENTITY,
)
from synapseclient.core.exceptions import (
    SynapseAuthorizationError,
    SynapseFileNotFoundError,
)
from synapseclient.models import (
    File,
    FileHandle,
    Folder,
    Link,
    Project,
    RecordSet,
    S3UploadDestination,
    UploadType,
)
from synapseclient.models.mixins import UploadDestinationMixin
from synapseclient.models.services.storage_location_check import (
    get_data_storage_location_id,
    is_moved,
    warn_if_destination_storage_location_differs,
    warn_if_storage_location_differs,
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
    """An UploadDestination REST response, as the api layer returns it."""
    return {"storageLocationId": storage_location_id, "uploadType": "S3"}


def _destination_model(storage_location_id: int) -> S3UploadDestination:
    """An upload destination model, as get_upload_destination_async returns it."""
    return S3UploadDestination(
        storage_location_id=storage_location_id, upload_type=UploadType.S3
    )


def _storage_warnings(logger: MagicMock) -> list[str]:
    """The storage location warnings logged on a mocked logger."""
    return [
        str(call.args[0])
        for call in logger.warning.call_args_list
        if "storage location" in str(call.args[0])
    ]


@pytest.fixture(autouse=True)
def mocked_logger(syn: Synapse):
    """Capture warnings logged through the test client."""
    with patch.object(syn, "logger") as logger:
        yield logger


class TestIsMoved:
    """Tests for is_moved."""

    @pytest.mark.parametrize(
        "entity_id, last_parent_id, existing_parent_id, expected",
        [
            # Retrieved or stored before: compared with that parent
            (SYN_123, OLD_PARENT_ID, None, True),
            (SYN_123, NEW_PARENT_ID, None, False),
            # Not retrieved, but found in Synapse while storing: compared with the
            # existing entity's parent
            (SYN_123, None, OLD_PARENT_ID, True),
            (SYN_123, None, NEW_PARENT_ID, False),
            # The last retrieved or stored parent is used before the existing
            # entity's
            (SYN_123, NEW_PARENT_ID, OLD_PARENT_ID, False),
            # Previous parent unknown: the move can't be detected
            (SYN_123, None, None, False),
            # A new entity, without an ID, isn't a move
            (None, OLD_PARENT_ID, OLD_PARENT_ID, False),
        ],
        ids=[
            "last_parent_differs",
            "last_parent_same",
            "existing_parent_differs",
            "existing_parent_same",
            "last_parent_used_before_existing",
            "previous_parent_unknown",
            "new_entity",
        ],
    )
    def test_is_moved(
        self, entity_id, last_parent_id, existing_parent_id, expected
    ) -> None:
        # GIVEN a folder being stored in NEW_PARENT_ID, with its last retrieved or
        # stored state and the folder found in Synapse, if any
        folder = Folder(id=entity_id, parent_id=NEW_PARENT_ID)
        if last_parent_id:
            folder._last_persistent_instance = Folder(
                id=entity_id, parent_id=last_parent_id
            )
        existing_folder = (
            Folder(id=entity_id, parent_id=existing_parent_id)
            if existing_parent_id
            else None
        )

        # WHEN I check whether storing it moves it
        # THEN it is a move only if the previous parent is known and differs
        assert is_moved(folder, existing_folder) is expected


class TestWarnIfStorageLocationDiffers:
    """Tests for warn_if_storage_location_differs."""

    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn: Synapse) -> None:
        self.syn = syn

    @pytest.mark.parametrize(
        "current, destination",
        [(1, 1), ("12345", 12345)],
        ids=["same_int", "str_and_int"],
    )
    async def test_same_storage_location_does_not_warn(
        self, current, destination, mocked_logger
    ) -> None:
        # GIVEN a destination that uses the same storage location
        with patch(
            CHECK_PATCH,
            new_callable=AsyncMock,
            return_value=_destination(destination),
        ) as mocked_get:
            # WHEN I check
            await warn_if_storage_location_differs(
                entity_type="folder",
                entity_id=SYN_123,
                current_storage_location_id=current,
                destination_id=NEW_PARENT_ID,
                synapse_client=self.syn,
            )

        # THEN no warning is logged and the destination was looked up
        assert _storage_warnings(mocked_logger) == []
        mocked_get.assert_awaited_once_with(
            entity_id=NEW_PARENT_ID, synapse_client=self.syn
        )

    @pytest.mark.parametrize(
        "operation, gerund", [("move", "Moving"), ("copy", "Copying")]
    )
    async def test_different_storage_location_warns(
        self, operation, gerund, mocked_logger
    ) -> None:
        # GIVEN a destination that uses a different storage location
        with patch(
            CHECK_PATCH, new_callable=AsyncMock, return_value=_destination(12345)
        ):
            # WHEN I check
            await warn_if_storage_location_differs(
                entity_type="folder",
                entity_id=SYN_123,
                current_storage_location_id=1,
                destination_id=NEW_PARENT_ID,
                operation=operation,
                synapse_client=self.syn,
            )

        # THEN one warning names both storage locations and points to migration
        warnings = _storage_warnings(mocked_logger)
        assert len(warnings) == 1
        message = warnings[0]
        assert f"{gerund} folder {SYN_123} to {NEW_PARENT_ID}" in message
        assert "the data stays in storage location 1" in message
        assert "storage location 12345" in message

    async def test_no_current_storage_location_skips_check(self) -> None:
        # GIVEN an entity without a storage location, such as an external URL file
        with patch(CHECK_PATCH, new_callable=AsyncMock) as mocked_get:
            # WHEN I check
            await warn_if_storage_location_differs(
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
        "current_id, destination_id, should_warn",
        [(1, 1, False), (1, 12345, True)],
        ids=["same_location", "different_location_warns"],
    )
    async def test_move_warns_only_when_storage_location_differs(
        self, current_id, destination_id, should_warn, mocked_logger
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
                return_value=_destination_model(current_id),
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
            result = await folder.store_async(synapse_client=self.syn)

        # THEN the folder is moved
        mocked_store.assert_awaited_once()
        assert result.parent_id == NEW_PARENT_ID
        # AND a warning is logged only when the storage locations differ
        warnings = _storage_warnings(mocked_logger)
        assert len(warnings) == (1 if should_warn else 0)
        if should_warn:
            assert f"Moving folder {SYN_123}" in warnings[0]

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

    async def test_move_without_get_is_detected(self, mocked_logger) -> None:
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
                return_value=_destination_model(1),
            ),
            patch(
                CHECK_PATCH,
                new_callable=AsyncMock,
                return_value=_destination(12345),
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
            await folder.store_async(synapse_client=self.syn)

        # THEN the move is detected from the existing folder and warns
        assert len(_storage_warnings(mocked_logger)) == 1
        # AND the folder is still moved
        mocked_store.assert_awaited_once()

    async def test_update_without_get_or_parent_skips_check(self) -> None:
        # GIVEN a folder that wasn't retrieved first, given only an ID and a new
        # description
        folder = Folder(id=SYN_123, description="new description")
        existing = Folder(
            id=SYN_123, name=FOLDER_NAME, parent_id=OLD_PARENT_ID, etag=ETAG
        )

        # WHEN I store it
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
            result = await folder.store_async(synapse_client=self.syn)

        # THEN it isn't treated as a move, so neither upload destination is
        # looked up
        mocked_current.assert_not_awaited()
        mocked_destination.assert_not_awaited()
        # AND the folder is still updated in place
        mocked_store.assert_awaited_once()
        assert result.parent_id == OLD_PARENT_ID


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

    @pytest.mark.parametrize(
        "error",
        [
            SynapseAuthorizationError("not authorized"),
            SynapseFileNotFoundError("not found"),
        ],
        ids=["no_download_permission", "file_handle_not_found"],
    )
    async def test_unreadable_file_handle_returns_none(self, error) -> None:
        # GIVEN a file whose file handle isn't loaded and can't be read: the user
        # can't download it, or the handle doesn't exist
        file = File(id=SYN_123, data_file_handle_id=FILE_HANDLE_ID)

        # WHEN I get the storage location of its data
        with patch(DATA_LOOKUP_PATCH, new_callable=AsyncMock, side_effect=error):
            result = await get_data_storage_location_id(file, synapse_client=self.syn)

        # THEN the storage location is unknown instead of raising
        assert result is None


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
        "destination_id, should_warn",
        [(1, False), (12345, True)],
        ids=["same_location", "different_location_warns"],
    )
    async def test_move_warns_only_when_storage_location_differs(
        self, entity_class, module, destination_id, should_warn, mocked_logger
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
            result = await entity.store_async(synapse_client=self.syn)

        # THEN the entity is moved
        mocked_store.assert_awaited_once()
        assert result.parent_id == NEW_PARENT_ID
        # AND a warning is logged only when the storage locations differ
        assert len(_storage_warnings(mocked_logger)) == (1 if should_warn else 0)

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

    @pytest.mark.parametrize(
        "entity_class, module",
        [(File, "file"), (RecordSet, "recordset")],
        ids=["file", "record_set"],
    )
    async def test_move_without_download_permission(
        self, entity_class, module, mocked_logger
    ) -> None:
        # GIVEN a retrieved entity without its file handle, as for a user who can
        # edit it but can't download it, whose parent is changed
        entity = self._retrieved(entity_class)
        entity.file_handle = None
        entity._set_last_persistent_instance()
        entity.parent_id = NEW_PARENT_ID

        # WHEN I store it
        with (
            patch(
                DATA_LOOKUP_PATCH,
                new_callable=AsyncMock,
                side_effect=SynapseAuthorizationError("not authorized"),
            ),
            patch(CHECK_PATCH, new_callable=AsyncMock) as mocked_destination,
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
            result = await entity.store_async(synapse_client=self.syn)

        # THEN the entity is still moved, without a warning
        mocked_store.assert_awaited_once()
        assert result.parent_id == NEW_PARENT_ID
        mocked_destination.assert_not_awaited()
        assert _storage_warnings(mocked_logger) == []


TYPE_PATCH = "synapseclient.models.services.storage_location_check.get_entity_type"
WARN_PATCH = (
    "synapseclient.models.services.storage_location_check."
    "warn_if_storage_location_differs"
)


def _fake_get_async(entity):
    """A get_async to patch onto a model class. Returns the given entity and records
    each instance it was called on."""
    instances = []

    async def get_async(self, *, synapse_client=None):
        instances.append(self)
        return entity

    return get_async, instances


class TestWarnIfDestinationStorageLocationDiffers:
    """Tests for warn_if_destination_storage_location_differs.

    These tests check which storage location is compared and when the check is
    skipped. The comparison and the warning itself are covered by
    TestWarnIfStorageLocationDiffers.

    Most tests check a copy: move vs copy only changes the warning's wording. The
    one move-only behavior has its own test, test_move_to_current_parent_skips_check.
    """

    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn: Synapse) -> None:
        self.syn = syn

    @pytest.mark.parametrize(
        "entity_class, concrete_type, entity_type",
        [(File, FILE_ENTITY, "file"), (RecordSet, RECORD_SET_ENTITY, "record set")],
    )
    async def test_file_and_record_set_use_data_storage_location(
        self, entity_class, concrete_type, entity_type
    ) -> None:
        # GIVEN a file or record set with its data in storage location 1
        entity = entity_class(
            id=SYN_123,
            parent_id=OLD_PARENT_ID,
            data_file_handle_id=FILE_HANDLE_ID,
            file_handle=FileHandle(id=FILE_HANDLE_ID, storage_location_id=1),
        )
        get_async, instances = _fake_get_async(entity)
        with (
            patch(
                TYPE_PATCH,
                new_callable=AsyncMock,
                return_value=EntityHeader(id=SYN_123, type=concrete_type),
            ) as mocked_type,
            patch.object(entity_class, "get_async", get_async),
            patch(WARN_PATCH, new_callable=AsyncMock) as mocked_warn,
        ):
            # WHEN I check a copy of version 2 of it
            await warn_if_destination_storage_location_differs(
                entity_id=SYN_123,
                destination_id=NEW_PARENT_ID,
                operation="copy",
                version_number=2,
                synapse_client=self.syn,
            )

        # THEN the storage location of its data is compared with the destination
        mocked_warn.assert_awaited_once_with(
            entity_type=entity_type,
            entity_id=SYN_123,
            current_storage_location_id=1,
            destination_id=NEW_PARENT_ID,
            operation="copy",
            synapse_client=self.syn,
        )

        # AND its type is looked up first
        mocked_type.assert_awaited_once_with(entity_id=SYN_123, synapse_client=self.syn)
        # AND that version is retrieved without downloading it
        assert len(instances) == 1
        assert instances[0].id == SYN_123
        assert instances[0].version_number == 2
        assert instances[0].download_file is False

    @pytest.mark.parametrize(
        "container_class, concrete_type, entity_type",
        [(Folder, FOLDER_ENTITY, "folder"), (Project, PROJECT_ENTITY, "project")],
    )
    async def test_folder_and_project_use_upload_destination(
        self, container_class, concrete_type, entity_type
    ) -> None:
        # GIVEN a folder or project that uploads to storage location 12345
        container = container_class(id=SYN_123, parent_id=OLD_PARENT_ID)
        get_async, instances = _fake_get_async(container)
        with (
            patch(
                TYPE_PATCH,
                new_callable=AsyncMock,
                return_value=EntityHeader(id=SYN_123, type=concrete_type),
            ),
            patch.object(container_class, "get_async", get_async),
            patch.object(
                container_class,
                "get_upload_destination_async",
                new_callable=AsyncMock,
                return_value=_destination_model(12345),
            ),
            patch(WARN_PATCH, new_callable=AsyncMock) as mocked_warn,
        ):
            # WHEN I check a copy of it
            await warn_if_destination_storage_location_differs(
                entity_id=SYN_123,
                destination_id=NEW_PARENT_ID,
                operation="copy",
                synapse_client=self.syn,
            )

        # THEN the storage location it uploads to is compared with the destination
        mocked_warn.assert_awaited_once_with(
            entity_type=entity_type,
            entity_id=SYN_123,
            current_storage_location_id=12345,
            destination_id=NEW_PARENT_ID,
            operation="copy",
            synapse_client=self.syn,
        )
        # AND the folder or project is retrieved
        assert [instance.id for instance in instances] == [SYN_123]

    @pytest.mark.parametrize(
        "entity, concrete_type",
        [
            (
                File(
                    id=SYN_123,
                    parent_id=NEW_PARENT_ID,
                    data_file_handle_id=FILE_HANDLE_ID,
                ),
                FILE_ENTITY,
            ),
            (
                RecordSet(
                    id=SYN_123,
                    parent_id=NEW_PARENT_ID,
                    data_file_handle_id=FILE_HANDLE_ID,
                ),
                RECORD_SET_ENTITY,
            ),
            (Folder(id=SYN_123, parent_id=NEW_PARENT_ID), FOLDER_ENTITY),
        ],
        ids=["file", "record_set", "folder"],
    )
    async def test_move_to_current_parent_skips_check(
        self, entity, concrete_type
    ) -> None:
        # GIVEN an entity that is already in the destination. A file or record set
        # whose file handle isn't loaded would otherwise look up its data's storage
        # location.
        get_async, _ = _fake_get_async(entity)
        with (
            patch(
                TYPE_PATCH,
                new_callable=AsyncMock,
                return_value=EntityHeader(id=SYN_123, type=concrete_type),
            ),
            patch.object(type(entity), "get_async", get_async),
            patch(DATA_LOOKUP_PATCH, new_callable=AsyncMock) as mocked_data_lookup,
            patch.object(
                UploadDestinationMixin,
                "get_upload_destination_async",
                new_callable=AsyncMock,
            ) as mocked_upload_destination,
            patch(WARN_PATCH, new_callable=AsyncMock) as mocked_warn,
        ):
            # WHEN I check a "move" to its current parent
            await warn_if_destination_storage_location_differs(
                entity_id=SYN_123,
                destination_id=NEW_PARENT_ID,
                operation="move",
                synapse_client=self.syn,
            )

        # THEN no storage location is looked up, and nothing is compared
        mocked_data_lookup.assert_not_awaited()
        mocked_upload_destination.assert_not_awaited()
        mocked_warn.assert_not_awaited()

    @pytest.mark.parametrize(
        "container_class, concrete_type",
        [(Folder, FOLDER_ENTITY), (Project, PROJECT_ENTITY)],
    )
    async def test_copy_without_files_skips_check(
        self, container_class, concrete_type
    ) -> None:
        # GIVEN a folder or project copy that excludes files
        get_async, instances = _fake_get_async(container_class(id=SYN_123))
        with (
            patch(
                TYPE_PATCH,
                new_callable=AsyncMock,
                return_value=EntityHeader(id=SYN_123, type=concrete_type),
            ),
            patch.object(container_class, "get_async", get_async),
            patch.object(
                container_class, "get_upload_destination_async", new_callable=AsyncMock
            ) as mocked_current,
            patch(CHECK_PATCH, new_callable=AsyncMock) as mocked_destination,
        ):
            # WHEN I check it
            await warn_if_destination_storage_location_differs(
                entity_id=SYN_123,
                destination_id=NEW_PARENT_ID,
                operation="copy",
                exclude_types=["file"],
                synapse_client=self.syn,
            )

        # THEN the folder or project isn't retrieved, and no storage location is
        # looked up
        assert instances == []
        mocked_current.assert_not_awaited()
        mocked_destination.assert_not_awaited()

    @pytest.mark.parametrize(
        "concrete_type", [LINK_ENTITY, TABLE_ENTITY], ids=["link", "table"]
    )
    async def test_other_entity_types_skip_check(self, concrete_type) -> None:
        # GIVEN a link or a table
        with (
            patch(
                TYPE_PATCH,
                new_callable=AsyncMock,
                return_value=EntityHeader(id=SYN_123, type=concrete_type),
            ),
            patch.object(Link, "get_async", new_callable=AsyncMock) as mocked_get,
            patch(CHECK_PATCH, new_callable=AsyncMock) as mocked_destination,
            patch(WARN_PATCH, new_callable=AsyncMock) as mocked_warn,
        ):
            # WHEN I check a copy of it
            await warn_if_destination_storage_location_differs(
                entity_id=SYN_123,
                destination_id=NEW_PARENT_ID,
                operation="copy",
                synapse_client=self.syn,
            )

        # THEN only its type is looked up: it isn't retrieved, and nothing is
        # compared
        mocked_get.assert_not_awaited()
        mocked_destination.assert_not_awaited()
        mocked_warn.assert_not_awaited()
