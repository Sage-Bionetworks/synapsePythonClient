"""Protocol for the specific methods of this class that have synchronous counterparts
generated at runtime."""

from typing import TYPE_CHECKING, Protocol

from synapseclient import Synapse

if TYPE_CHECKING:
    from synapseclient.models.upload_destination import UploadDestination


class UploadDestinationSynchronousProtocol(Protocol):
    """
    The protocol for methods that are asynchronous but also
    have a synchronous counterpart that may also be called.
    """

    def get_upload_destination(
        self,
        *,
        synapse_client: Synapse | None = None,
    ) -> "UploadDestination":
        """Get where a new upload to this entity's location is stored.

        Synapse resolves the storage location that the entity inherits from its
        parents, and falls back to the default Synapse storage (storage location
        ID `1`) when none of them set one. This differs from `get_project_setting`
        on a Folder or Project, which only returns a setting set directly on that
        entity.

        For a File or RecordSet, this is the upload destination of the place the
        entity is in, not where the entity's existing data is stored. The existing
        data's storage location is `file_handle.storage_location_id`.

        Arguments:
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            The upload destination. It is an instance of the
            [UploadDestination][synapseclient.models.UploadDestination] subclass
            that matches the destination's type, for example
            [S3UploadDestination][synapseclient.models.S3UploadDestination] for
            the default Synapse storage.

        Raises:
            ValueError: If the entity does not have an id set.

        Example: Get the storage location that a folder uploads to
            &nbsp;
            Print the ID of the storage location that new files in a folder go to.
            ```python
            import synapseclient
            from synapseclient.models import Folder

            syn = synapseclient.login()

            folder = Folder(id="syn123")
            destination = folder.get_upload_destination()
            print(destination.storage_location_id)
            ```
        """
        return None
