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
        ID `1`) when none of them set one.

        This is the upload destination of the folder or project the entity is in,
        not where the entity's existing data is stored. The existing data's storage
        location is `file_handle.storage_location_id`.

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

        Example: Compare a file's storage location with its upload destination
            &nbsp;
            Print where a file's data is stored, and where a new upload to the
            file's folder would be stored.
            ```python
            import synapseclient
            from synapseclient.models import File

            syn = synapseclient.login()

            file = File(id="syn123", download_file=False).get()
            destination = file.get_upload_destination()
            print(file.file_handle.storage_location_id)
            print(destination.storage_location_id)
            ```

        Example: Get the upload destination of a record set
            &nbsp;
            Print where a new upload to the record set's folder would be stored.
            ```python
            import synapseclient
            from synapseclient.models import RecordSet

            syn = synapseclient.login()

            record_set = RecordSet(id="syn456")
            destination = record_set.get_upload_destination()
            print(destination.storage_location_id)
            ```
        """
        return None
