"""Checks that stop an entity from being moved or copied to a place that uses a
different storage location.

Moving or copying an entity changes where it appears in Synapse, but not where its
data is stored. Raising an error here stops data from staying in a storage location
the destination doesn't use, and points users to migration instead.
"""

from typing import Optional, Union

from synapseclient import Synapse
from synapseclient.api import get_upload_destination


async def ensure_same_storage_location(
    *,
    entity_type: str,
    entity_id: str,
    current_storage_location_id: Optional[Union[int, str]],
    destination_id: str,
    operation: str = "move",
    synapse_client: Optional[Synapse] = None,
) -> None:
    """Raise an error if an entity's storage location differs from the storage
    location that the destination uploads to.

    Arguments:
        entity_type: The kind of entity, used in the error message, for example
            "folder" or "file".
        entity_id: The Synapse ID of the entity being moved or copied.
        current_storage_location_id: The storage location the entity uses now. For a
            Folder, this is its upload destination. For a File or RecordSet, it is
            the storage location of its data. If None (for example, a file with an
            external URL), the check is skipped.
        destination_id: The Synapse ID of the new parent or copy destination.
        operation: The operation being checked, used in the error message: "move"
            or "copy".
        synapse_client: If not passed in and caching was not disabled by
            `Synapse.allow_client_caching(False)` this will use the last created
            instance from the Synapse class constructor.

    Raises:
        ValueError: If the two storage locations differ.
    """
    if current_storage_location_id is None:
        return

    destination = await get_upload_destination(
        entity_id=destination_id, synapse_client=synapse_client
    )
    destination_storage_location_id = destination.get("storageLocationId")

    if str(current_storage_location_id) != str(destination_storage_location_id):
        raise ValueError(
            f"Cannot {operation} {entity_type} {entity_id} to {destination_id}: the "
            f"{entity_type} uses storage location {current_storage_location_id}, but "
            f"{destination_id} uses storage location "
            f"{destination_storage_location_id}. A {operation} doesn't change where "
            "the data is stored. To change where the data is stored, migrate it, or "
            "download and re-upload it. See 'Move, copy, or migrate files' under "
            "Further Reading in the Python client docs."
        )
