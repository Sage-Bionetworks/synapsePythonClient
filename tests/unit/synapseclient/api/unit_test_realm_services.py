"""Unit tests for realm_services functions."""

from unittest.mock import AsyncMock, patch

import pytest

import synapseclient.api.realm_services as realm_services

REALM_ID = "0"
PRINCIPALS_RESPONSE = {
    "realmId": REALM_ID,
    "anonymousUser": "273950",
    "publicGroup": "273949",
    "authenticatedUsers": "273948",
    "administrativeGroup": "1",
}


@pytest.mark.parametrize(
    "function_name, kwargs, expected_uri, response",
    [
        ("list_realm_ids", {}, "/realm/list", {"realms": ["0", "1"]}),
        (
            "get_realm",
            {"realm_id": REALM_ID},
            f"/realm/{REALM_ID}",
            {"id": REALM_ID, "name": "Synapse", "createdOn": "2026-01-01"},
        ),
        (
            "get_realm_principals",
            {"realm_id": REALM_ID},
            f"/realm/{REALM_ID}/principals",
            PRINCIPALS_RESPONSE,
        ),
        (
            "get_current_realm_principals",
            {},
            "/realm/principals",
            PRINCIPALS_RESPONSE,
        ),
    ],
)
@patch("synapseclient.Synapse")
async def test_realm_service_calls_expected_uri(
    mock_synapse, function_name, kwargs, expected_uri, response
):
    # GIVEN a mock client that returns a response
    mock_client = AsyncMock()
    mock_synapse.get_client.return_value = mock_client
    mock_client.rest_get_async.return_value = response

    # WHEN I call the service function
    result = await getattr(realm_services, function_name)(**kwargs)

    # THEN I expect one GET to the expected URI and the raw response
    assert result == response
    mock_client.rest_get_async.assert_awaited_once_with(uri=expected_uri)
