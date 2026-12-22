"""Warnings for when an entity is moved or copied to a place that uses a different
storage location.

Moving or copying an entity changes where it appears in Synapse, but not where its
data is stored. Some users want exactly that, so these checks only warn: they tell
users that the data stays where it is, and point them to migration if they want to
change that.
"""

from typing import TYPE_CHECKING, Literal

from synapseclient import Synapse
from synapseclient.api import get_entity_type, get_upload_destination
from synapseclient.api.file_services import get_file_handle_for_download_async
from synapseclient.core.constants.concrete_types import (
    FILE_ENTITY,
    FOLDER_ENTITY,
    PROJECT_ENTITY,
    RECORD_SET_ENTITY,
)
from synapseclient.core.exceptions import (
    SynapseAuthorizationError,
    SynapseFileNotFoundError,
)

if TYPE_CHECKING:
    from synapseclient.models import File, Folder, RecordSet


def is_moved(
    entity: "File | RecordSet | Folder",
    existing_entity: "File | RecordSet | Folder | None",
) -> bool:
    """Whether storing an entity moves it to a new parent. Used by `store_async`
    before the entity is stored, without calling Synapse.

    The previous parent comes from the entity's last retrieved or stored state, or
    else from `existing_entity`. When neither is known, for example when
    create_or_update is False and the entity wasn't retrieved first, the move isn't
    detected.

    Arguments:
        entity: The entity being stored, with its new `parent_id`.
        existing_entity: The entity found in Synapse while storing, if any.

    Returns:
        True if the entity already exists and its parent changed.
    """
    previous_parent_id = (
        entity._last_persistent_instance.parent_id
        if entity._last_persistent_instance
        else (existing_entity.parent_id if existing_entity else None)
    )
    return bool(
        entity.id and previous_parent_id and entity.parent_id != previous_parent_id
    )


async def get_data_storage_location_id(
    entity: "File | RecordSet",
    *,
    synapse_client: Synapse | None = None,
) -> int | str | None:
    """Get the storage location of the data that a File or RecordSet points to.

    Uses the entity's `file_handle` when it matches `data_file_handle_id`, which is
    the case after `get` or an upload. Otherwise, retrieves the file handle from
    Synapse.

    Arguments:
        entity: The File or RecordSet.
        synapse_client: If not passed in and caching was not disabled by
            `Synapse.allow_client_caching(False)` this will use the last created
            instance from the Synapse class constructor.

    Returns:
        The storage location ID of the data, or None if the entity has no file
        handle, the file handle has no storage location (for example, an external
        URL), the user can't download the file and so can't read its file handle,
        or the file handle doesn't exist.
    """
    if not entity.data_file_handle_id:
        return None

    file_handle = entity.file_handle
    if file_handle and str(file_handle.id) == str(entity.data_file_handle_id):
        return file_handle.storage_location_id

    try:
        response = await get_file_handle_for_download_async(
            file_handle_id=entity.data_file_handle_id,
            synapse_id=entity.id,
            entity_type="FileEntity",
            synapse_client=synapse_client,
        )
    except (SynapseAuthorizationError, SynapseFileNotFoundError):
        # The file handle can't be read: the user can't download the file, or the
        # handle doesn't exist. The storage location is unknown, so skip the check
        # rather than block the operation. If the handle doesn't exist, the store
        # that follows fails on it.
        return None
    return response.get("fileHandle", {}).get("storageLocationId")


async def warn_if_storage_location_differs(
    *,
    entity_type: str,
    entity_id: str,
    current_storage_location_id: int | str | None,
    destination_id: str,
    operation: str = "move",
    synapse_client: Synapse | None = None,
) -> None:
    """Log a warning if an entity's storage location differs from the storage
    location that the destination uploads to.

    Arguments:
        entity_type: The kind of entity, used in the warning, for example
            "folder" or "file".
        entity_id: The Synapse ID of the entity being moved or copied.
        current_storage_location_id: The storage location the entity uses now. For a
            Folder, this is its upload destination. For a File or RecordSet, it is
            the storage location of its data. If None (for example, a file with an
            external URL), the check is skipped.
        destination_id: The Synapse ID of the new parent or copy destination.
        operation: The operation being checked, used in the warning: "move" or
            "copy".
        synapse_client: If not passed in and caching was not disabled by
            `Synapse.allow_client_caching(False)` this will use the last created
            instance from the Synapse class constructor.
    """
    if current_storage_location_id is None:
        return

    destination = await get_upload_destination(
        entity_id=destination_id, synapse_client=synapse_client
    )
    destination_storage_location_id = destination.get("storageLocationId")

    if str(current_storage_location_id) != str(destination_storage_location_id):
        client = Synapse.get_client(synapse_client=synapse_client)
        gerund = "Moving" if operation == "move" else "Copying"
        client.logger.warning(
            f"{gerund} {entity_type} {entity_id} to {destination_id}: the "
            f"{entity_type} uses storage location {current_storage_location_id}, but "
            f"{destination_id} uses storage location "
            f"{destination_storage_location_id}. A {operation} doesn't change where "
            "data is stored, so the data stays in storage location "
            f"{current_storage_location_id}. To store it in storage location "
            f"{destination_storage_location_id}, migrate it, or download and "
            "re-upload it. See 'Move, copy, or migrate files' in the Python client "
            "docs."
        )


async def warn_if_destination_storage_location_differs(
    *,
    entity_id: str,
    destination_id: str,
    operation: Literal["move", "copy"],
    version_number: int | None = None,
    exclude_types: list[str] | None = None,
    synapse_client: Synapse | None = None,
) -> None:
    """Log a warning if a move or copy would leave an entity's data in a different
    storage location than the destination.

    For a File or RecordSet, compares where its data is stored. For a Folder or
    Project, compares the storage location it uploads to. Other entity types, such
    as tables and links, aren't checked. The check is skipped for a move to the
    entity's current parent, and for a copy of a Folder or Project that excludes
    files, because then no data is copied.

    Arguments:
        entity_id: The Synapse ID of the entity being moved or copied.
        destination_id: The Synapse ID of the new parent or copy destination.
        operation: "move" or "copy".
        version_number: The version of a File being copied. Defaults to the latest.
        exclude_types: The entity types excluded from a copy, for example
            ["file", "table", "link"].
        synapse_client: If not passed in and caching was not disabled by
            `Synapse.allow_client_caching(False)` this will use the last created
            instance from the Synapse class constructor.
    """
    # Imported lazily: synapseclient.models imports this module
    from synapseclient.models import File, Folder, Project, RecordSet

    # Get the type first with a small request, so other entity types skip the
    # full get
    entity_header = await get_entity_type(
        entity_id=entity_id, synapse_client=synapse_client
    )
    entity_class, entity_type = {
        FILE_ENTITY: (File, "file"),
        RECORD_SET_ENTITY: (RecordSet, "record set"),
        FOLDER_ENTITY: (Folder, "folder"),
        PROJECT_ENTITY: (Project, "project"),
    }.get(entity_header.type, (None, None))
    if entity_class is None:
        return

    if entity_class in (File, RecordSet):
        entity = await entity_class(
            id=entity_id, version_number=version_number, download_file=False
        ).get_async(synapse_client=synapse_client)
    else:
        # A folder or project copy that excludes files copies no data
        if "file" in (exclude_types or []):
            return
        entity = await entity_class(id=entity_id).get_async(
            synapse_client=synapse_client
        )

    # Not a move: the entity stays where it is
    if operation == "move" and entity.parent_id == destination_id:
        return

    if entity_class in (File, RecordSet):
        current_storage_location_id = await get_data_storage_location_id(
            entity, synapse_client=synapse_client
        )
    else:
        upload_destination = await get_upload_destination(
            entity_id=entity_id, synapse_client=synapse_client
        )
        current_storage_location_id = upload_destination.get("storageLocationId")

    await warn_if_storage_location_differs(
        entity_type=entity_type,
        entity_id=entity_id,
        current_storage_location_id=current_storage_location_id,
        destination_id=destination_id,
        operation=operation,
        synapse_client=synapse_client,
    )
