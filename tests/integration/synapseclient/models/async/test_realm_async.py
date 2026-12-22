"""Integration tests for Realm and RealmPrincipals."""

from synapseclient import Synapse
from synapseclient.models import Realm, RealmPrincipals


class TestRealmPrincipals:
    """Integration tests for RealmPrincipals."""

    async def test_get_principals_of_caller_realm(self, syn: Synapse) -> None:
        # WHEN I get the principals of the realm of the test user
        principals = await RealmPrincipals().get_async(synapse_client=syn)

        # THEN the realm and its group principal IDs are set
        assert principals.realm_id
        assert principals.public_group
        assert principals.authenticated_users


class TestRealm:
    """Integration tests for Realm."""

    async def test_realm_of_caller_is_listed_and_matches(self, syn: Synapse) -> None:
        # GIVEN the principals of the realm of the test user
        caller_principals = await RealmPrincipals().get_async(synapse_client=syn)

        # WHEN I list the realms
        realms = await Realm.list_async(synapse_client=syn)

        # THEN the realm of the test user is in the list
        assert caller_principals.realm_id in [realm.id for realm in realms]

        # AND I can get that realm by its ID
        realm = await Realm(id=caller_principals.realm_id).get_async(synapse_client=syn)
        assert realm.id == caller_principals.realm_id
        assert realm.name

        # AND the principals by realm ID are the same as those of the caller
        principals = await realm.get_principals_async(synapse_client=syn)
        assert principals == caller_principals
