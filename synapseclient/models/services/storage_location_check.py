"""Warnings for when an entity is moved or copied to a place that uses a different
storage location.

Moving or copying an entity changes where it appears in Synapse, but not where its
data is stored. Some users want exactly that, so these checks only warn: they tell
users that the data stays where it is, and point them to migration if they want to
change that.
"""

from typing import TYPE_CHECKING

from synapseclient import Synapse
from synapseclient.api import get_upload_destination
from synapseclient.api.file_services import get_file_handle_for_download_async

if TYPE_CHECKING:
    from synapseclient.models import File, RecordSet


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
        handle or the file handle has no storage location (for example, an external
        URL).
    """
    if not entity.data_file_handle_id:
        return None

    file_handle = entity.file_handle
    if file_handle and str(file_handle.id) == str(entity.data_file_handle_id):
        return file_handle.storage_location_id

    response = await get_file_handle_for_download_async(
        file_handle_id=entity.data_file_handle_id,
        synapse_id=entity.id,
        entity_type="FileEntity",
        synapse_client=synapse_client,
    )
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
        gerund = "Moving" if operation == "move" else "Copying"
        Synapse.get_client(synapse_client=synapse_client).logger.warning(
            f"{gerund} {entity_type} {entity_id} to {destination_id}: the "
            f"{entity_type} uses storage location {current_storage_location_id}, but "
            f"{destination_id} uses storage location "
            f"{destination_storage_location_id}. A {operation} doesn't change where "
            "data is stored, so the data stays in storage location "
            f"{current_storage_location_id}. To store it in storage location "
            f"{destination_storage_location_id}, migrate it, or download and "
            "re-upload it. See 'Move, copy, or migrate files' under Further Reading "
            "in the Python client docs."
        )


async def warn_if_move_storage_location_differs(
    *,
    entity_id: str,
    destination_id: str,
    synapse_client: Synapse | None = None,
) -> None:
    """Log a warning if a move would leave an entity in a different storage
    location than its new parent.

    For a File or RecordSet, compares where its data is stored. For a Folder,
    compares its own storage location. Other entity types, such as tables and
    links, aren't checked. A Project can't be moved, so it isn't checked either.

    Arguments:
        entity_id: The Synapse ID of the entity being moved.
        destination_id: The Synapse ID of the new parent.
        synapse_client: If not passed in and caching was not disabled by
            `Synapse.allow_client_caching(False)` this will use the last created
            instance from the Synapse class constructor.
    """
    # Imported lazily: synapseclient.operations imports synapseclient.models
    from synapseclient.models import File, Folder, RecordSet
    from synapseclient.operations import FileOptions, LinkOptions, get_async

    entity = await get_async(
        entity_id,
        file_options=FileOptions(download_file=False),
        # Check the Link itself, not the entity it points to
        link_options=LinkOptions(follow_link=False),
        synapse_client=synapse_client,
    )

    # Not a move: the entity stays where it is
    if entity.parent_id == destination_id:
        return

    if isinstance(entity, (File, RecordSet)):
        entity_type = "file" if isinstance(entity, File) else "record set"
        current_storage_location_id = await get_data_storage_location_id(
            entity, synapse_client=synapse_client
        )
    elif isinstance(entity, Folder):
        entity_type = "folder"
        upload_destination = await entity.get_upload_destination_async(
            synapse_client=synapse_client
        )
        current_storage_location_id = upload_destination.get("storageLocationId")
    else:
        return

    await warn_if_storage_location_differs(
        entity_type=entity_type,
        entity_id=entity_id,
        current_storage_location_id=current_storage_location_id,
        destination_id=destination_id,
        operation="move",
        synapse_client=synapse_client,
    )


async def warn_if_copy_storage_location_differs(
    *,
    entity_id: str,
    destination_id: str,
    version_number: int | None = None,
    exclude_types: list[str] | None = None,
    synapse_client: Synapse | None = None,
) -> None:
    """Log a warning if a copy would point to data in a different storage location
    than the destination.

    For a File, compares where the data of the version being copied is stored. For a
    Folder or Project, compares its own storage location; the check is skipped when
    files are excluded from the copy, because then no data is copied. Other entity
    types, such as tables and links, aren't checked.

    Arguments:
        entity_id: The Synapse ID of the entity being copied.
        destination_id: The Synapse ID of the copy destination.
        version_number: The version of a File being copied. Defaults to the latest.
        exclude_types: The entity types excluded from the copy, for example
            ["file", "table", "link"].
        synapse_client: If not passed in and caching was not disabled by
            `Synapse.allow_client_caching(False)` this will use the last created
            instance from the Synapse class constructor.
    """
    # Imported lazily: synapseclient.operations imports synapseclient.models
    from synapseclient.models import File, Folder, Project
    from synapseclient.operations import FileOptions, LinkOptions, get_async

    entity = await get_async(
        entity_id,
        version_number=version_number,
        file_options=FileOptions(download_file=False),
        # Check the Link itself, not the entity it points to
        link_options=LinkOptions(follow_link=False),
        synapse_client=synapse_client,
    )

    if isinstance(entity, File):
        entity_type = "file"
        current_storage_location_id = await get_data_storage_location_id(
            entity, synapse_client=synapse_client
        )
    elif isinstance(entity, (Folder, Project)):
        if "file" in (exclude_types or []):
            return
        entity_type = type(entity).__name__.lower()
        upload_destination = await entity.get_upload_destination_async(
            synapse_client=synapse_client
        )
        current_storage_location_id = upload_destination.get("storageLocationId")
    else:
        return

    await warn_if_storage_location_differs(
        entity_type=entity_type,
        entity_id=entity_id,
        current_storage_location_id=current_storage_location_id,
        destination_id=destination_id,
        operation="copy",
        synapse_client=synapse_client,
    )
