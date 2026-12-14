"""Tests for the synapseclient.models.realm module."""

from unittest.mock import AsyncMock, patch

import pytest

from synapseclient import Synapse
from synapseclient.core.constants.concrete_types import (
    OAUTH_IDENTITY_PROVIDER,
    SYNAPSE_IDENTITY_PROVIDER,
)
from synapseclient.models import IdentityProvider, Realm, RealmPrincipals

REALM_ID = "0"
REALM_RESPONSE = {
    "id": REALM_ID,
    "name": "Synapse",
    "createdOn": "2026-01-01T00:00:00.000Z",
    "identityProvider": [
        {"concreteType": SYNAPSE_IDENTITY_PROVIDER},
        {"concreteType": OAUTH_IDENTITY_PROVIDER, "provider": "ORCID"},
    ],
}
PRINCIPALS_RESPONSE = {
    "realmId": REALM_ID,
    "anonymousUser": "273950",
    "publicGroup": "273949",
    "authenticatedUsers": "273948",
    "administrativeGroup": "1",
}
EXPECTED_PRINCIPALS = RealmPrincipals(
    realm_id=REALM_ID,
    anonymous_user="273950",
    public_group="273949",
    authenticated_users="273948",
    administrative_group="1",
)


class TestRealm:
    """Tests for the Realm class."""

    @pytest.fixture(autouse=True, scope="function")
    def init(self, syn: Synapse) -> None:
        self.syn = syn

    def test_fill_from_dict(self) -> None:
        # WHEN I fill a Realm from a REST response
        realm = Realm().fill_from_dict(REALM_RESPONSE)

        # THEN each field is mapped, including both identity provider types
        assert realm.id == REALM_ID
        assert realm.name == "Synapse"
        assert realm.created_on == "2026-01-01T00:00:00.000Z"
        assert realm.identity_providers == [
            IdentityProvider(concrete_type=SYNAPSE_IDENTITY_PROVIDER, provider=None),
            IdentityProvider(concrete_type=OAUTH_IDENTITY_PROVIDER, provider="ORCID"),
        ]

    def test_fill_from_dict_without_identity_providers(self) -> None:
        # WHEN the response has no identityProvider key
        realm = Realm().fill_from_dict({"id": REALM_ID})

        # THEN the list is empty
        assert realm.identity_providers == []

    @pytest.mark.parametrize("realm_id", [REALM_ID, int(REALM_ID)])
    async def test_get_async(self, realm_id: str | int) -> None:
        with patch(
            "synapseclient.models.realm.get_realm",
            new_callable=AsyncMock,
            return_value=REALM_RESPONSE,
        ) as mock_get_realm:
            # WHEN I get a realm by ID, as a string or as an integer
            realm = await Realm(id=realm_id).get_async(synapse_client=self.syn)

            # THEN the API is called with the ID and the result is filled
            mock_get_realm.assert_awaited_once_with(
                realm_id=REALM_ID, synapse_client=self.syn
            )
            assert realm.name == "Synapse"
            assert len(realm.identity_providers) == 2

    @pytest.mark.parametrize("realm_id", [None, "", "  "])
    @pytest.mark.parametrize("method_name", ["get_async", "get_principals_async"])
    async def test_method_without_id_raises(
        self, method_name: str, realm_id: str | None
    ) -> None:
        with (
            patch(
                "synapseclient.models.realm.get_realm", new_callable=AsyncMock
            ) as mock_get_realm,
            patch(
                "synapseclient.models.realm.get_realm_principals",
                new_callable=AsyncMock,
            ) as mock_get_principals,
        ):
            # WHEN I call the method on a Realm without an ID, or with an empty ID
            # THEN a ValueError is raised and no API call is made
            with pytest.raises(ValueError, match="Realm must have an id"):
                await getattr(Realm(id=realm_id), method_name)(synapse_client=self.syn)
            mock_get_realm.assert_not_awaited()
            mock_get_principals.assert_not_awaited()

    async def test_list_async(self) -> None:
        with (
            patch(
                "synapseclient.models.realm.list_realm_ids",
                new_callable=AsyncMock,
                return_value={"realms": ["0", "1"]},
            ) as mock_list,
            patch(
                "synapseclient.models.realm.get_realm", new_callable=AsyncMock
            ) as mock_get_realm,
        ):
            # WHEN I list the realms
            realms = await Realm.list_async(synapse_client=self.syn)

            # THEN I get one Realm with only an ID for each realm ID
            mock_list.assert_awaited_once_with(synapse_client=self.syn)
            mock_get_realm.assert_not_awaited()
            assert realms == [Realm(id="0"), Realm(id="1")]
            assert all(realm.name is None for realm in realms)

    async def test_list_async_empty(self) -> None:
        with patch(
            "synapseclient.models.realm.list_realm_ids",
            new_callable=AsyncMock,
            return_value={},
        ):
            # WHEN the response has no realms key
            realms = await Realm.list_async(synapse_client=self.syn)

            # THEN the result is an empty list
            assert realms == []

    async def test_get_principals_async(self) -> None:
        with patch(
            "synapseclient.models.realm.get_realm_principals",
            new_callable=AsyncMock,
            return_value=PRINCIPALS_RESPONSE,
        ) as mock_get_principals:
            # WHEN I get the principals of a realm
            principals = await Realm(id=REALM_ID).get_principals_async(
                synapse_client=self.syn
            )

            # THEN the API is called with the realm ID
            mock_get_principals.assert_awaited_once_with(
                realm_id=REALM_ID, synapse_client=self.syn
            )
            assert principals == EXPECTED_PRINCIPALS


class TestRealmPrincipals:
    """Tests for the RealmPrincipals class."""

    @pytest.fixture(autouse=True, scope="function")
    def init(self, syn: Synapse) -> None:
        self.syn = syn

    def test_fill_from_dict(self) -> None:
        # WHEN I fill a RealmPrincipals from a REST response
        principals = RealmPrincipals().fill_from_dict(PRINCIPALS_RESPONSE)

        # THEN each field is mapped
        assert principals == EXPECTED_PRINCIPALS

    async def test_get_async_without_realm_id(self) -> None:
        with (
            patch(
                "synapseclient.models.realm.get_current_realm_principals",
                new_callable=AsyncMock,
                return_value=PRINCIPALS_RESPONSE,
            ) as mock_current,
            patch(
                "synapseclient.models.realm.get_realm_principals",
                new_callable=AsyncMock,
            ) as mock_by_id,
        ):
            # WHEN I get the principals without a realm ID
            principals = await RealmPrincipals().get_async(synapse_client=self.syn)

            # THEN the principals of the realm of the caller are returned
            mock_current.assert_awaited_once_with(synapse_client=self.syn)
            mock_by_id.assert_not_awaited()
            assert principals == EXPECTED_PRINCIPALS

    @pytest.mark.parametrize("realm_id", [REALM_ID, int(REALM_ID)])
    async def test_get_async_with_realm_id(self, realm_id: str | int) -> None:
        with (
            patch(
                "synapseclient.models.realm.get_current_realm_principals",
                new_callable=AsyncMock,
            ) as mock_current,
            patch(
                "synapseclient.models.realm.get_realm_principals",
                new_callable=AsyncMock,
                return_value=PRINCIPALS_RESPONSE,
            ) as mock_by_id,
        ):
            # WHEN I get the principals with a realm ID, as a string or as an integer
            principals = await RealmPrincipals(realm_id=realm_id).get_async(
                synapse_client=self.syn
            )

            # THEN the principals of that realm are returned
            mock_by_id.assert_awaited_once_with(
                realm_id=REALM_ID, synapse_client=self.syn
            )
            mock_current.assert_not_awaited()
            assert principals == EXPECTED_PRINCIPALS

    @pytest.mark.parametrize("realm_id", ["", "  "])
    async def test_get_async_with_empty_realm_id_raises(self, realm_id: str) -> None:
        with (
            patch(
                "synapseclient.models.realm.get_current_realm_principals",
                new_callable=AsyncMock,
            ) as mock_current,
            patch(
                "synapseclient.models.realm.get_realm_principals",
                new_callable=AsyncMock,
            ) as mock_by_id,
        ):
            # WHEN I get the principals with an empty realm ID
            # THEN a ValueError is raised and no API call is made
            with pytest.raises(ValueError, match="must not be an empty string"):
                await RealmPrincipals(realm_id=realm_id).get_async(
                    synapse_client=self.syn
                )
            mock_current.assert_not_awaited()
            mock_by_id.assert_not_awaited()
