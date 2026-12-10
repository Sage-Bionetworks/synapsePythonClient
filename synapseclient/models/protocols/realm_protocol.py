"""Protocol for the specific methods of this class that have synchronous counterparts
generated at runtime."""

from typing import TYPE_CHECKING, Optional, Protocol

from synapseclient import Synapse

if TYPE_CHECKING:
    from synapseclient.models import Realm, RealmPrincipals


class RealmSynchronousProtocol(Protocol):
    """
    The protocol for methods that are asynchronous but also
    have a synchronous counterpart that may also be called.
    """

    def get(self, *, synapse_client: Optional[Synapse] = None) -> "Realm":
        """
        Gets a realm from Synapse by its ID.

        Arguments:
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            The Realm object.

        Raises:
            ValueError: If the Realm object does not have an id.

        Example: Get a realm by ID
            &nbsp;
            Get the details of the realm with the ID "0".
            ```python
            from synapseclient import Synapse
            from synapseclient.models import Realm

            syn = Synapse()
            syn.login()

            realm = Realm(id="0").get()
            print(realm)
            ```
        """
        return self

    @classmethod
    def list(cls, *, synapse_client: Optional[Synapse] = None) -> list["Realm"]:
        """
        Lists the realms in Synapse. Each Realm object in the result has only its
        id set. Call get on a Realm object to get its other fields.

        Arguments:
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            A list of Realm objects, one for each realm ID.

        Example: List the realm IDs
            &nbsp;
            Get the ID of each realm in Synapse.
            ```python
            from synapseclient import Synapse
            from synapseclient.models import Realm

            syn = Synapse()
            syn.login()

            realms = Realm.list()
            print([realm.id for realm in realms])
            ```
        """
        return []

    def get_principals(
        self, *, synapse_client: Optional[Synapse] = None
    ) -> "RealmPrincipals":
        """
        Gets the principals of this realm.

        Arguments:
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            The RealmPrincipals object for this realm.

        Raises:
            ValueError: If the Realm object does not have an id.

        Example: Get the principals of a realm
            &nbsp;
            Get the principal ID of the public group of the realm with the ID "0".
            ```python
            from synapseclient import Synapse
            from synapseclient.models import Realm

            syn = Synapse()
            syn.login()

            principals = Realm(id="0").get_principals()
            print(principals.public_group)
            ```
        """
        from synapseclient.models import RealmPrincipals

        return RealmPrincipals()


class RealmPrincipalsSynchronousProtocol(Protocol):
    """
    The protocol for methods that are asynchronous but also
    have a synchronous counterpart that may also be called.
    """

    def get(self, *, synapse_client: Optional[Synapse] = None) -> "RealmPrincipals":
        """
        Gets the principals of a realm from Synapse. If realm_id is set, the client
        gets the principals of that realm. If realm_id is None, the client gets the
        principals of the realm of the caller. This needs authentication.

        Arguments:
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            The RealmPrincipals object.

        Example: Get the principals of your realm
            &nbsp;
            Get the principal ID that represents all authenticated users in the
            realm of the logged-in user.
            ```python
            from synapseclient import Synapse
            from synapseclient.models import RealmPrincipals

            syn = Synapse()
            syn.login()

            principals = RealmPrincipals().get()
            print(principals.authenticated_users)
            ```
        """
        return self
