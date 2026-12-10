"""This module is responsible for exposing the services defined at:
<https://rest-docs.synapse.org/rest/#org.sagebionetworks.repo.web.controller.RealmController>
"""

from typing import TYPE_CHECKING, Any, Optional

if TYPE_CHECKING:
    from synapseclient import Synapse


async def list_realm_ids(
    *,
    synapse_client: Optional["Synapse"] = None,
) -> dict[str, Any]:
    """
    List the IDs of the current realms.

    <https://rest-docs.synapse.org/rest/GET/realm/list.html>

    Arguments:
        synapse_client: If not passed in and caching was not disabled by
            `Synapse.allow_client_caching(False)` this will use the last created
            instance from the Synapse class constructor.

    Returns:
        A dictionary representing a
        <https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/auth/RealmIdList.html>
    """
    from synapseclient import Synapse

    client = Synapse.get_client(synapse_client=synapse_client)
    response = await client.rest_get_async(uri="/realm/list")
    return response


async def get_realm(
    realm_id: str,
    *,
    synapse_client: Optional["Synapse"] = None,
) -> dict[str, Any]:
    """
    Retrieve a realm by its ID

    <https://rest-docs.synapse.org/rest/GET/realm/id.html>

    Arguments:
        realm_id: The ID of the realm.
        synapse_client: If not passed in and caching was not disabled by
            `Synapse.allow_client_caching(False)` this will use the last created
            instance from the Synapse class constructor.

    Returns:
        A dictionary representing a
        <https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/auth/Realm.html>
    """
    from synapseclient import Synapse

    client = Synapse.get_client(synapse_client=synapse_client)
    response = await client.rest_get_async(uri=f"/realm/{realm_id}")
    return response


async def get_realm_principals(
    realm_id: str,
    *,
    synapse_client: Optional["Synapse"] = None,
) -> dict[str, Any]:
    """
    Retrieve the principals for a realm

    <https://rest-docs.synapse.org/rest/GET/realm/id/principals.html>

    Arguments:
        realm_id: The ID of the realm.
        synapse_client: If not passed in and caching was not disabled by
            `Synapse.allow_client_caching(False)` this will use the last created
            instance from the Synapse class constructor.

    Returns:
        A dictionary representing a
        <https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/auth/RealmPrincipal.html>
    """
    from synapseclient import Synapse

    client = Synapse.get_client(synapse_client=synapse_client)
    response = await client.rest_get_async(uri=f"/realm/{realm_id}/principals")
    return response


async def get_current_realm_principals(
    *,
    synapse_client: Optional["Synapse"] = None,
) -> dict[str, Any]:
    """
    Retrieve the principals for a realm. This is the realm of the caller.
    Authentication is required.

    <https://rest-docs.synapse.org/rest/GET/realm/principals.html>

    Arguments:
        synapse_client: If not passed in and caching was not disabled by
            `Synapse.allow_client_caching(False)` this will use the last created
            instance from the Synapse class constructor.

    Returns:
        A dictionary representing a
        <https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/auth/RealmPrincipal.html>
    """
    from synapseclient import Synapse

    client = Synapse.get_client(synapse_client=synapse_client)
    response = await client.rest_get_async(uri="/realm/principals")
    return response
