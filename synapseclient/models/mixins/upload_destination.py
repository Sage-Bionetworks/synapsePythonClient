"""Mixin for entities that can report where new uploads to their location are stored."""

from synapseclient import Synapse
from synapseclient.api.entity_services import get_upload_destination
from synapseclient.core.async_utils import async_to_sync, otel_trace_method
from synapseclient.models.protocols.upload_destination_protocol import (
    UploadDestinationSynchronousProtocol,
)
from synapseclient.models.upload_destination import (
    UploadDestination,
    _upload_destination_from_dict,
)


@async_to_sync
class UploadDestinationMixin(UploadDestinationSynchronousProtocol):
    """Mixin for entities that can report their upload destination.

    In order to use this mixin, the class must have an `id` attribute.
    """

    @otel_trace_method(
        method_to_trace_name=lambda self, **kwargs: (
            f"{type(self).__name__}_GetUploadDestination: "
            f"ID: {self.id}, Name: {self.name}"
        )
    )
    async def get_upload_destination_async(
        self,
        *,
        synapse_client: Synapse | None = None,
    ) -> UploadDestination:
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
            import asyncio

            import synapseclient
            from synapseclient.models import File

            syn = synapseclient.login()


            async def main():
                file = await File(id="syn123", download_file=False).get_async()
                destination = await file.get_upload_destination_async()
                print(file.file_handle.storage_location_id)
                print(destination.storage_location_id)


            asyncio.run(main())
            ```

        Example: Get the upload destination of a record set
            &nbsp;
            Print where a new upload to the record set's folder would be stored.
            ```python
            import asyncio

            import synapseclient
            from synapseclient.models import RecordSet

            syn = synapseclient.login()


            async def main():
                record_set = RecordSet(id="syn456")
                destination = await record_set.get_upload_destination_async()
                print(destination.storage_location_id)


            asyncio.run(main())
            ```
        """
        if not self.id:
            raise ValueError("The entity must have an id set.")

        response = await get_upload_destination(
            entity_id=self.id, synapse_client=synapse_client
        )
        return _upload_destination_from_dict(response)
