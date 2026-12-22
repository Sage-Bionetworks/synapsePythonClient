"""Models for Synapse realms. A realm is a separate sign-in space inside Synapse,
with its own identity providers and its own principals.

All classes in this module are read-only. They have no store or delete methods.

Classes:
    IdentityProvider: The data for one sign-in provider of a realm. It has no API
        methods. Only Realm.fill_from_dict makes these objects.
    Realm: A realm and its identity providers. Realm.fill_from_dict makes one
        IdentityProvider object for each item in the identityProvider list of the
        REST response.
    RealmPrincipals: The principal IDs of one realm (anonymous user, public group,
        authenticated users, and administrative group). Use these IDs when you
        share an entity with the public or with all authenticated users. Each
        realm has different IDs.

Each model method calls one function in synapseclient/api/realm_services.py:
    Realm.list_async calls list_realm_ids (GET /realm/list). The REST response
        has only realm IDs, thus each Realm object has only its id set. Call
        get_async on each Realm object to get its other fields.
    Realm.get_async calls get_realm (GET /realm/{id}).
    Realm.get_principals_async does not call the API directly. It makes a
        RealmPrincipals object with the realm ID and calls its get_async method.
    RealmPrincipals.get_async calls get_realm_principals
        (GET /realm/{id}/principals) if realm_id is set. If realm_id is None, it
        calls get_current_realm_principals (GET /realm/principals), which gets
        the principals of the realm of the caller. This needs authentication.

The api functions return dictionaries. The models change them into dataclasses
with fill_from_dict. The async_to_sync decorator makes the sync methods, and
protocols/realm_protocol.py has their signatures.
"""

from dataclasses import dataclass, field
from typing import Any

from synapseclient import Synapse
from synapseclient.api import (
    get_current_realm_principals,
    get_realm,
    get_realm_principals,
    list_realm_ids,
)
from synapseclient.core.async_utils import async_to_sync, otel_trace_method
from synapseclient.models.protocols.realm_protocol import (
    RealmPrincipalsSynchronousProtocol,
    RealmSynchronousProtocol,
)


@dataclass()
class IdentityProvider:
    """
    An identity provider which may be used in a realm. This one class represents
    both implementations of the Synapse IdentityProvider interface:
    SynapseIdentityProvider and OAuthIdentityProvider. In practice the constructor
    is not called directly by the client.

    <https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/auth/IdentityProvider.html>

    Attributes:
        concrete_type: Indicates which implementation of IdentityProvider the object
            represents. For example
            org.sagebionetworks.repo.model.auth.SynapseIdentityProvider or
            org.sagebionetworks.repo.model.auth.OAuthIdentityProvider.
        provider: The OAuth provider, for example GOOGLE_OAUTH_2_0 or ORCID. None
            for a SynapseIdentityProvider.
    """

    concrete_type: str | None = None
    """Indicates which implementation of IdentityProvider the object represents."""

    provider: str | None = None
    """The OAuth provider. None for a SynapseIdentityProvider."""

    def fill_from_dict(self, identity_provider: dict[str, Any]) -> "IdentityProvider":
        """
        Converts a response from the REST API into this dataclass.

        Arguments:
            identity_provider: The response from the REST API.

        Returns:
            The IdentityProvider object.
        """
        self.concrete_type = identity_provider.get("concreteType", None)
        self.provider = identity_provider.get("provider", None)
        return self


@dataclass()
@async_to_sync
class Realm(RealmSynchronousProtocol):
    """
    A security realm for partitioning principals and resources. Realms are
    read-only in the client.

    <https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/auth/Realm.html>

    Attributes:
        id: Unique identifier of the realm.
        name: Unique name of the realm.
        created_on: The date this realm was created.
        identity_providers: Identity providers which may be used in the realm. No
            two realms may share an identity provider.

    Example: List the realms and get each one
        &nbsp;
        Get the IDs of all realms, then get the details of each realm.
        ```python
        from synapseclient import Synapse
        from synapseclient.models import Realm

        syn = Synapse()
        syn.login()

        for realm in Realm.list():
            realm.get()
            print(realm.name, realm.identity_providers)
        ```

    Example: Get the principals of a realm
        &nbsp;
        Get the principal IDs for the public group and the authenticated users of
        a realm.
        ```python
        from synapseclient import Synapse
        from synapseclient.models import Realm

        syn = Synapse()
        syn.login()

        principals = Realm(id="0").get_principals()
        print(principals.public_group, principals.authenticated_users)
        ```
    """

    id: str | None = None
    """Unique identifier of the realm."""

    name: str | None = None
    """Unique name of the realm."""

    created_on: str | None = field(default=None, compare=False)
    """The date this realm was created."""

    identity_providers: list[IdentityProvider] = field(
        default_factory=list, compare=False
    )
    """Identity providers which may be used in the realm. No two realms may share an
    identity provider."""

    def __post_init__(self) -> None:
        """Converts the id to a string, so that Realm(id=0) and Realm(id="0") are
        the same."""
        if self.id is not None:
            self.id = str(self.id)

    def fill_from_dict(self, realm: dict[str, Any]) -> "Realm":
        """
        Converts a response from the REST API into this dataclass.

        Arguments:
            realm: The response from the REST API.

        Returns:
            The Realm object.
        """
        self.id = realm.get("id", None)
        self.name = realm.get("name", None)
        self.created_on = realm.get("createdOn", None)
        self.identity_providers = [
            IdentityProvider().fill_from_dict(identity_provider)
            for identity_provider in realm.get("identityProvider", None) or []
        ]
        return self

    @otel_trace_method(
        method_to_trace_name=lambda self, **kwargs: f"Realm_Get: ID: {self.id}, Name: {self.name}"
    )
    async def get_async(self, *, synapse_client: Synapse | None = None) -> "Realm":
        """
        Gets a realm from Synapse by its ID.

        Arguments:
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            The Realm object.

        Raises:
            ValueError: If the Realm object does not have an id, or if the id is
                an empty string.

        Example: Get a realm by ID
            &nbsp;
            Get the details of the realm with the ID "0".
            ```python
            import asyncio
            from synapseclient import Synapse
            from synapseclient.models import Realm

            syn = Synapse()
            syn.login()

            async def main():
                realm = await Realm(id="0").get_async()
                print(realm)

            asyncio.run(main())
            ```
        """
        if self.id is None or not self.id.strip():
            raise ValueError("Realm must have an id to get it from Synapse.")
        response = await get_realm(realm_id=self.id, synapse_client=synapse_client)
        return self.fill_from_dict(response)

    @classmethod
    @otel_trace_method(method_to_trace_name=lambda cls, **kwargs: "Realm_List")
    async def list_async(
        cls, *, synapse_client: Synapse | None = None
    ) -> list["Realm"]:
        """
        Lists the realms in Synapse. Each Realm object in the result has only its
        id set. Call get_async on a Realm object to get its other fields.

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
            import asyncio
            from synapseclient import Synapse
            from synapseclient.models import Realm

            syn = Synapse()
            syn.login()

            async def main():
                realms = await Realm.list_async()
                print([realm.id for realm in realms])

            asyncio.run(main())
            ```
        """
        response = await list_realm_ids(synapse_client=synapse_client)
        return [cls(id=realm_id) for realm_id in response.get("realms", None) or []]

    @otel_trace_method(
        method_to_trace_name=lambda self, **kwargs: f"Realm_Get_Principals: ID: {self.id}, Name: {self.name}"
    )
    async def get_principals_async(
        self, *, synapse_client: Synapse | None = None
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
            ValueError: If the Realm object does not have an id, or if the id is
                an empty string.

        Example: Get the principals of a realm
            &nbsp;
            Get the principal ID of the public group of the realm with the ID "0".
            ```python
            import asyncio
            from synapseclient import Synapse
            from synapseclient.models import Realm

            syn = Synapse()
            syn.login()

            async def main():
                principals = await Realm(id="0").get_principals_async()
                print(principals.public_group)

            asyncio.run(main())
            ```
        """
        if self.id is None or not self.id.strip():
            raise ValueError("Realm must have an id to get its principals.")
        return await RealmPrincipals(realm_id=self.id).get_async(
            synapse_client=synapse_client
        )


@dataclass()
@async_to_sync
class RealmPrincipals(RealmPrincipalsSynchronousProtocol):
    """
    The principals associated with a security realm. Use these principal IDs when
    you share an entity with the public or with all authenticated users. The IDs
    are different in each realm.

    <https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/auth/RealmPrincipal.html>

    Attributes:
        realm_id: ID of the realm with which the principals are associated. If it is
            None when you call get, the client gets the principals of the realm of
            the caller.
        anonymous_user: The principal id representing an anonymous user in the
            realm.
        public_group: The principal id representing all users, including
            unauthenticated ones, in the realm.
        authenticated_users: The principal id representing all authenticated users
            in the realm.
        administrative_group: The principal id representing the administrative
            Group in the realm.

    Example: Get the principals of your realm
        &nbsp;
        Get the principal IDs of the realm of the logged-in user.
        ```python
        from synapseclient import Synapse
        from synapseclient.models import RealmPrincipals

        syn = Synapse()
        syn.login()

        principals = RealmPrincipals().get()
        print(principals.public_group, principals.authenticated_users)
        ```

    Example: Get the principals of a specified realm
        &nbsp;
        Get the principal IDs of the realm with the ID "0".
        ```python
        from synapseclient import Synapse
        from synapseclient.models import RealmPrincipals

        syn = Synapse()
        syn.login()

        principals = RealmPrincipals(realm_id="0").get()
        print(principals)
        ```
    """

    realm_id: str | None = None
    """ID of the realm with which the principals are associated."""

    anonymous_user: str | None = None
    """The principal id representing an anonymous user in the realm."""

    public_group: str | None = None
    """The principal id representing all users, including unauthenticated ones, in
    the realm."""

    authenticated_users: str | None = None
    """The principal id representing all authenticated users in the realm."""

    administrative_group: str | None = None
    """The principal id representing the administrative Group in the realm."""

    def __post_init__(self) -> None:
        """Converts the realm_id to a string, so that RealmPrincipals(realm_id=0)
        and RealmPrincipals(realm_id="0") are the same."""
        if self.realm_id is not None:
            self.realm_id = str(self.realm_id)

    def fill_from_dict(self, principals: dict[str, Any]) -> "RealmPrincipals":
        """
        Converts a response from the REST API into this dataclass.

        Arguments:
            principals: The response from the REST API.

        Returns:
            The RealmPrincipals object.
        """
        self.realm_id = principals.get("realmId", None)
        self.anonymous_user = principals.get("anonymousUser", None)
        self.public_group = principals.get("publicGroup", None)
        self.authenticated_users = principals.get("authenticatedUsers", None)
        self.administrative_group = principals.get("administrativeGroup", None)
        return self

    @otel_trace_method(
        method_to_trace_name=lambda self, **kwargs: f"RealmPrincipals_Get: Realm ID: {self.realm_id}"
    )
    async def get_async(
        self, *, synapse_client: Synapse | None = None
    ) -> "RealmPrincipals":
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

        Raises:
            ValueError: If realm_id is an empty string.

        Example: Get the principals of your realm
            &nbsp;
            Get the principal ID that represents all authenticated users in the
            realm of the logged-in user.
            ```python
            import asyncio
            from synapseclient import Synapse
            from synapseclient.models import RealmPrincipals

            syn = Synapse()
            syn.login()

            async def main():
                principals = await RealmPrincipals().get_async()
                print(principals.authenticated_users)

            asyncio.run(main())
            ```
        """
        if self.realm_id is not None:
            if not self.realm_id.strip():
                raise ValueError(
                    "RealmPrincipals realm_id must not be an empty string."
                )
            response = await get_realm_principals(
                realm_id=self.realm_id, synapse_client=synapse_client
            )
        else:
            response = await get_current_realm_principals(synapse_client=synapse_client)
        return self.fill_from_dict(response)
