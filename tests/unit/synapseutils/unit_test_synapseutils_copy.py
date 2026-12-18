import json
import uuid
from unittest.mock import AsyncMock, call, patch

import pytest

import synapseclient
import synapseutils
from synapseutils.copy_functions import (
    _batch_iterator_generator,
    _copy_file_handles_batch,
    _create_batch_file_handle_copy_request,
)

STORAGE_LOCATION_CHECK = (
    "synapseclient.models.services.storage_location_check."
    "warn_if_destination_storage_location_differs"
)


@pytest.fixture
def skip_storage_location_check():
    """Skip the storage location check that copy() runs for the entity it copies,
    for tests about other copy behavior."""
    with patch(STORAGE_LOCATION_CHECK, new_callable=AsyncMock) as mocked_check:
        yield mocked_check


def test_copyWiki_empty_Wiki(syn):
    entity = {"id": "syn123"}
    with (
        patch.object(syn, "getWikiHeaders", return_value=None),
        patch.object(syn, "get", return_value=entity),
    ):
        synapseutils.copyWiki(syn, "syn123", "syn456", updateLinks=False)


def test_copyWiki_input_validation(syn):
    to_copy = [
        {"id": "8688", "title": "A Test Wiki"},
        {"id": "8689", "title": "A sub-wiki", "parentId": "8688"},
        {"id": "8690", "title": "A sub-sub-wiki", "parentId": "8689"},
    ]
    wiki = {"id": "8786", "title": "A Test Wiki", "markdown": "some text"}
    entity = {"id": "syn123"}
    expected_calls = [
        call({"id": "syn123"}, "4"),
        call({"id": "syn123"}, "8688"),
        call({"id": "syn123"}, "8689"),
        call({"id": "syn123"}, "8690"),
    ]
    with (
        patch.object(syn, "getWikiHeaders", return_value=to_copy),
        patch.object(syn, "get", return_value=entity),
        patch.object(syn, "getWiki", return_value=wiki) as mock_getWiki,
        patch.object(syn, "store", return_value=wiki),
    ):
        synapseutils.copyWiki(
            syn,
            "syn123",
            "syn456",
            entitySubPageId="8688",
            destinationSubPageId="4",
            updateLinks=False,
        )
        mock_getWiki.assert_has_calls(expected_calls)

        synapseutils.copyWiki(
            syn,
            "syn123",
            "syn456",
            entitySubPageId=8688.0,
            destinationSubPageId=4.0,
            updateLinks=False,
        )
        mock_getWiki.assert_has_calls(expected_calls)

        pytest.raises(
            ValueError,
            synapseutils.copyWiki,
            syn,
            "syn123",
            "syn456",
            entitySubPageId="some_string",
            updateLinks=False,
        )


class TestCopyFileHandles:
    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn):
        self.syn = syn

    @pytest.fixture(scope="function", autouse=True)
    def setup_method(self):
        self.patch_private_copy = patch.object(
            synapseutils.copy_functions, "_copy_file_handles_batch"
        )
        self.mock_private_copy = self.patch_private_copy.start()

    def teardown_method(self):
        self.patch_private_copy.stop()

    def test_copy_file_handles__invalid_input_params_branch1(self):
        file_handles = ["test"]
        obj_types = []
        obj_ids = ["123"]
        with pytest.raises(ValueError):
            synapseutils.copyFileHandles(self.syn, file_handles, obj_types, obj_ids)
        self.mock_private_copy.assert_not_called()

    def test_copy_file_handles__invalid_input_params_branch2(self):
        file_handles = ["test"]
        obj_types = ["FileEntity"]
        obj_ids = ["123"]
        new_con_type = []
        with pytest.raises(ValueError):
            synapseutils.copyFileHandles(
                self.syn, file_handles, obj_types, obj_ids, new_con_type
            )
        self.mock_private_copy.assert_not_called()

    def test_copy_file_handles__invalid_input_params_branch3(self):
        file_handles = ["test"]
        obj_types = ["FileEntity"]
        obj_ids = ["123"]
        new_con_type = ["text/plain"]
        new_file_name = []
        with pytest.raises(ValueError):
            synapseutils.copyFileHandles(
                self.syn, file_handles, obj_types, obj_ids, new_con_type, new_file_name
            )
        self.mock_private_copy.assert_not_called()

    def test_copy_file_handles__multiple_batch_calls(self):
        synapseutils.copy_functions.MAX_FILE_HANDLE_PER_COPY_REQUEST = (
            1  # set batch size to 1
        )
        file_handles = ["789", "NotAccessibleFile"]
        obj_types = ["FileEntity", "FileEntity"]
        obj_ids = ["0987", "2352"]
        con_types = [None, "text/plain"]
        file_names = [None, "testName"]

        expected_calls = [
            (
                (
                    self.syn,
                    file_handles[0:1],
                    obj_types[0:1],
                    obj_ids[0:1],
                    con_types[0:1],
                    file_names[0:1],
                ),
            ),
            (
                (
                    self.syn,
                    file_handles[1:2],
                    obj_types[1:2],
                    obj_ids[1:2],
                    con_types[1:2],
                    file_names[1:2],
                ),
            ),
        ]

        return_val_1 = [
            {
                "newFileHandle": {
                    "contentMd5": "alpha_num_1",
                    "bucketName": "bucket.sagebase.org",
                    "fileName": "Name1.txt",
                    "createdBy": "111",
                    "contentSize": 16,
                    "concreteType": "type1",
                    "etag": "etag1",
                    "id": "0987",
                    "storageLocationId": 1,
                    "createdOn": "2019-07-24T21:49:40.615Z",
                    "contentType": "text/plain",
                    "key": "key1",
                },
                "originalFileHandleId": "789",
            }
        ]

        return_val_2 = [
            {"failureCode": "UNAUTHORIZED", "originalFileHandleId": "NotAccessibleFile"}
        ]

        expected_return = return_val_1 + return_val_2

        self.mock_private_copy.side_effect = [
            return_val_1,
            return_val_2,
        ]  # define multiple returns
        result = synapseutils.copyFileHandles(
            self.syn, file_handles, obj_types, obj_ids, con_types, file_names
        )
        assert expected_calls == self.mock_private_copy.call_args_list

        assert result == expected_return
        assert self.mock_private_copy.call_count == 2


class TestProtectedCopyFileHandlesBatch:
    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn):
        self.syn = syn

    @pytest.fixture(scope="function", autouse=True)
    def setup_method(self):
        self.patch_restPOST = patch.object(self.syn, "restPOST")
        self.mock_restPOST = self.patch_restPOST.start()

    def teardown_method(self):
        self.patch_restPOST.stop()

    def test__copy_file_handles_batch__two_file_handles(self):
        file_handles = ["123", "456"]
        obj_types = ["FileEntity", "FileEntity"]
        obj_ids = ["321", "645"]
        con_types = [None, "text/plain"]
        file_names = [None, "test"]
        expected_input = {
            "copyRequests": [
                {
                    "originalFile": {
                        "fileHandleId": "123",
                        "associateObjectId": "321",
                        "associateObjectType": "FileEntity",
                    },
                    "newContentType": None,
                    "newFileName": None,
                },
                {
                    "originalFile": {
                        "fileHandleId": "456",
                        "associateObjectId": "645",
                        "associateObjectType": "FileEntity",
                    },
                    "newContentType": "text/plain",
                    "newFileName": "test",
                },
            ]
        }
        return_val = [
            {
                "newFileHandle": {
                    "contentMd5": "alpha_num_1",
                    "bucketName": "bucket.sagebase.org",
                    "fileName": "Name1.txt",
                    "createdBy": "111",
                    "contentSize": 16,
                    "concreteType": "type1",
                    "etag": "etag1",
                    "id": "123",
                    "storageLocationId": 1,
                    "createdOn": "2019-07-24T21:49:40.615Z",
                    "contentType": "text/plain",
                    "key": "key1",
                },
                "originalFileHandleId": "122",
            },
            {
                "newFileHandle": {
                    "contentMd5": "alpha_num2",
                    "bucketName": "bucket.sagebase.org",
                    "fileName": "Name2.txt",
                    "createdBy": "111",
                    "contentSize": 5,
                    "concreteType": "type2",
                    "etag": "etag2",
                    "id": "456",
                    "storageLocationId": 1,
                    "createdOn": "2019-07-24T21:49:40.638Z",
                    "contentType": "text/plain",
                    "key": "key2",
                },
                "originalFileHandleId": "124",
            },
        ]
        post_return_val = {"copyResults": return_val}
        self.mock_restPOST.return_value = post_return_val
        result = _copy_file_handles_batch(
            self.syn, file_handles, obj_types, obj_ids, con_types, file_names
        )
        assert result == return_val
        self.mock_restPOST.assert_called_once_with(
            "/filehandles/copy",
            body=json.dumps(expected_input),
            endpoint=self.syn.fileHandleEndpoint,
        )


class TestProtectedCreateBatchFileHandleCopyRequest:
    def test__create_batch_file_handle_copy_request__no_optional_params(self):
        file_handle_ids = ["123"]
        obj_types = ["FileEntity"]
        obj_ids = ["321"]
        new_con_types = []
        new_file_names = []
        expected_result = {
            "copyRequests": [
                {
                    "originalFile": {
                        "fileHandleId": "123",
                        "associateObjectId": "321",
                        "associateObjectType": "FileEntity",
                    },
                    "newFileName": None,
                    "newContentType": None,
                }
            ]
        }
        result = _create_batch_file_handle_copy_request(
            file_handle_ids, obj_types, obj_ids, new_con_types, new_file_names
        )
        assert expected_result == result

    def test__create_batch_file_handle_copy_request__two_file_request(self):
        file_handle_ids = ["345", "789"]
        obj_types = ["FileEntity", "FileEntity"]
        obj_ids = ["543", "987"]
        new_con_types = [None, "text/plain"]
        new_file_names = [None, "test"]
        expected_result = {
            "copyRequests": [
                {
                    "originalFile": {
                        "fileHandleId": "345",
                        "associateObjectId": "543",
                        "associateObjectType": "FileEntity",
                    },
                    "newFileName": None,
                    "newContentType": None,
                },
                {
                    "originalFile": {
                        "fileHandleId": "789",
                        "associateObjectId": "987",
                        "associateObjectType": "FileEntity",
                    },
                    "newFileName": "test",
                    "newContentType": "text/plain",
                },
            ]
        }
        result = _create_batch_file_handle_copy_request(
            file_handle_ids, obj_types, obj_ids, new_con_types, new_file_names
        )
        assert expected_result == result


class TestProtectedBatchIteratorGenerator:
    def test__batch_iterator_generator__empty_iterable(self):
        iterables = []
        batch_size = 2
        with pytest.raises(ValueError):
            list(_batch_iterator_generator(iterables, batch_size))

    def test__batch_iterator_generator__single_iterable(self):
        iterables = ["ABCDEFG"]
        batch_size = 3
        expected_result_list = [["ABC"], ["DEF"], ["G"]]
        result_list = list(_batch_iterator_generator(iterables, batch_size))
        assert expected_result_list == result_list

    def test__batch_iterator_generator__two_iterables(self):
        iterables = [[1, 2, 3], [4, 5, 6]]
        batch_size = 2
        expected_result_list = [[[1, 2], [4, 5]], [[3], [6]]]
        result_list = list(_batch_iterator_generator(iterables, batch_size))
        assert expected_result_list == result_list


@pytest.mark.parametrize("forceVersionToggle", [True, False])
def test_change_file_metadata(syn, forceVersionToggle):
    with (
        patch.object(syn, "get") as get_mock,
        patch.object(syn, "_getFileHandleDownload") as fh_mock,
        patch("synapseutils.copy_functions.copyFileHandles") as copy_mock,
        patch.object(syn, "store") as store_mock,
    ):
        copy_result = {"failureCode": None, "newFileHandle": {"id": 123}}
        copy_mock.return_value = [copy_result]
        synapseutils.changeFileMetaData(syn, "syn123", forceVersion=forceVersionToggle)
        get_mock.assert_called_once()
        fh_mock.assert_called_once()
        copy_mock.assert_called_once()
        store_mock.assert_called_once_with(
            get_mock.return_value, forceVersion=forceVersionToggle
        )


@pytest.mark.usefixtures("skip_storage_location_check")
class TestCopyPermissions:
    """Test copy entities with different permissions"""

    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn):
        self.syn = syn

    @pytest.fixture(scope="function", autouse=True)
    def setup_method(self):
        self.project_entity = synapseclient.Project(
            name=str(uuid.uuid4()), id="syn1234"
        )
        self.second_project = synapseclient.Project(
            name=str(uuid.uuid4()), id="syn2345"
        )
        self.file_ent = synapseclient.File(
            name="File", parent=self.project_entity.id, id="syn3456"
        )

    def test_dont_copy_read_permissions(self):
        """Entities with READ permissions not copied"""
        permissions = {"canDownload": False}
        with (
            patch.object(self.syn, "get", return_value=self.file_ent) as patch_syn_get,
            patch.object(
                self.syn, "restGET", return_value=permissions
            ) as patch_rest_get,
        ):
            copied_file = synapseutils.copy(
                self.syn,
                self.file_ent,
                destinationId=self.second_project.id,
                skipCopyWikiPage=True,
            )
            assert copied_file == dict()
            patch_syn_get.assert_called_once_with(self.file_ent, downloadFile=False)
            rest_call = "/entity/{}/permissions".format(self.file_ent.id)
            patch_rest_get.assert_called_once_with(rest_call)


@pytest.mark.usefixtures("skip_storage_location_check")
class TestCopyAccessRestriction:
    """Test that entities with access restrictions aren't copied"""

    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn):
        self.syn = syn

    @pytest.fixture(scope="function", autouse=True)
    def setup_method(self):
        self.project_entity = synapseclient.Project(
            name=str(uuid.uuid4()), id="syn1234"
        )
        self.second_project = synapseclient.Project(
            name=str(uuid.uuid4()), id="syn2345"
        )
        self.file_ent = synapseclient.File(name="File", parent=self.project_entity.id)
        self.file_ent.id = "syn3456"

    def test_copy_entity_access_requirements(self):
        # TEST: Entity with access requirement not copied
        access_requirements = {"results": ["fee", "fi"]}
        permissions = {"canDownload": True}
        with (
            patch.object(self.syn, "get", return_value=self.file_ent) as patch_syn_get,
            patch.object(
                self.syn, "restGET", side_effects=[permissions, access_requirements]
            ) as patch_rest_get,
        ):
            copied_file = synapseutils.copy(
                self.syn,
                self.file_ent,
                destinationId=self.second_project.id,
                skipCopyWikiPage=True,
            )
            assert copied_file == dict()
            patch_syn_get.assert_called_once_with(self.file_ent, downloadFile=False)
            calls = [
                call("/entity/{}/accessRequirement".format(self.file_ent.id)),
                call("/entity/{}/permissions".format(self.file_ent.id)),
            ]
            patch_rest_get.assert_has_calls(calls=calls, any_order=True)


@pytest.mark.usefixtures("skip_storage_location_check")
class TestCopy:
    """Test that certain entities aren't copied"""

    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn):
        self.syn = syn

    @pytest.fixture(scope="function", autouse=True)
    def setup_method(self):
        self.project_entity = synapseclient.Project(
            name=str(uuid.uuid4()), id="syn1234"
        )
        self.second_project = synapseclient.Project(
            name=str(uuid.uuid4()), id="syn2345"
        )
        self.file_ent = synapseclient.File(name="File", parent=self.project_entity.id)
        self.file_ent.id = "syn3456"

    def test_no_copy_types(self):
        """Docker repositories and EntityViews aren't copied"""
        access_requirements = {"results": []}
        permissions = {"canDownload": True}
        with (
            patch.object(
                self.syn, "get", return_value=self.project_entity
            ) as patch_syn_get,
            patch.object(
                self.syn, "restGET", side_effect=[permissions, access_requirements]
            ) as patch_rest_get,
            patch.object(self.syn, "getChildren") as patch_get_children,
            patch.object(self.syn, "store") as patch_store,
        ):
            copied_project = synapseutils.copy(
                self.syn,
                self.project_entity,
                destinationId=self.second_project.id,
                skipCopyWikiPage=True,
            )
            assert copied_project == {self.project_entity.id: self.second_project.id}
            calls = [
                call(self.project_entity, downloadFile=False),
                call(self.second_project.id),
            ]
            patch_syn_get.assert_has_calls(calls)
            calls = [
                call("/entity/{}/permissions".format(self.project_entity.id)),
                call("/entity/{}/accessRequirement".format(self.project_entity.id)),
            ]
            patch_rest_get.assert_has_calls(calls)
            patch_get_children.assert_called_once_with(
                self.project_entity, includeTypes=["folder", "file", "table", "link"]
            )
            # Normally this would be the destination project entity - But because the
            # `get` method is mocked, the `store` method is called with the same entity.
            patch_store.assert_called_once_with(self.project_entity)


class TestCopyStorageLocationCheck:
    """copy() checks storage locations once, for the entity it copies, after the
    entity passes the copy's own checks."""

    PERMISSIONS = {"canDownload": True}
    NO_ACCESS_REQUIREMENTS = {"results": []}

    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn):
        self.syn = syn

    @pytest.fixture(scope="function", autouse=True)
    def setup_method(self):
        self.project_entity = synapseclient.Project(name="Project", id="syn1234")
        self.second_project = synapseclient.Project(name="Project 2", id="syn2345")
        self.file_ent = synapseclient.File(
            name="File", parent=self.project_entity.id, id="syn3456"
        )

    @pytest.mark.parametrize(
        "entity, copy_kwargs, expected_version, expected_exclude_types",
        [
            ("entity", {"version": 2, "excludeTypes": ["table"]}, 2, ["table"]),
            # An ID with a version suffix (2) that differs from the `version`
            # argument (None or 1). copy() ignores the suffix: only the `version`
            # argument picks the version that's copied. The two differ on purpose,
            # so the test fails if the check reads the version from the suffix.
            ("syn3456.2", {}, None, []),
            ("syn3456.2", {"version": 1}, 1, []),
            # A local file path, which syn.get resolves to a stored file by MD5
            ("/data/file.csv", {}, None, []),
        ],
        ids=[
            "entity",
            "id_with_version_suffix",
            "id_with_version_suffix_and_arg",
            "local_file_path",
        ],
    )
    def test_check_runs_with_copy_arguments(
        self, entity, copy_kwargs, expected_version, expected_exclude_types
    ):
        # GIVEN an entity, an ID or a path to copy with some copy arguments
        if entity == "entity":
            entity = self.file_ent

        # WHEN I copy it
        with (
            patch(STORAGE_LOCATION_CHECK, new_callable=AsyncMock) as mocked_check,
            patch.object(self.syn, "get", return_value=self.file_ent) as mocked_get,
            patch.object(
                self.syn,
                "restGET",
                side_effect=[self.PERMISSIONS, self.NO_ACCESS_REQUIREMENTS],
            ),
            patch(
                "synapseutils.copy_functions._copyFile", return_value="syn9999"
            ) as mocked_copy_file,
        ):
            synapseutils.copy(
                self.syn,
                entity,
                destinationId=self.second_project.id,
                skipCopyWikiPage=True,
                **copy_kwargs,
            )

        # THEN the check gets the ID that syn.get resolved, the `version` argument
        # and the excluded types
        mocked_check.assert_awaited_once_with(
            entity_id=self.file_ent.id,
            destination_id=self.second_project.id,
            operation="copy",
            version_number=expected_version,
            exclude_types=expected_exclude_types,
            synapse_client=self.syn,
        )
        # AND syn.get resolves the entity as given
        mocked_get.assert_called_once_with(entity, downloadFile=False)
        # AND the file is copied
        mocked_copy_file.assert_called_once()

    def test_check_runs_once_for_project_with_children(self):
        # GIVEN a project with a file in it
        def get(entity, **kwargs):
            if entity == self.second_project.id:
                return self.second_project
            if entity == self.file_ent.id:
                return self.file_ent
            return self.project_entity

        # WHEN I copy the project
        with (
            patch(STORAGE_LOCATION_CHECK, new_callable=AsyncMock) as mocked_check,
            patch.object(self.syn, "get", side_effect=get),
            patch.object(
                self.syn,
                "restGET",
                side_effect=[self.PERMISSIONS, self.NO_ACCESS_REQUIREMENTS] * 2,
            ),
            patch.object(
                self.syn, "getChildren", return_value=[{"id": self.file_ent.id}]
            ),
            patch.object(self.syn, "store"),
            patch(
                "synapseutils.copy_functions._copyFile", return_value="syn9999"
            ) as mocked_copy_file,
        ):
            synapseutils.copy(
                self.syn,
                self.project_entity,
                destinationId=self.second_project.id,
                skipCopyWikiPage=True,
            )

        # THEN the file in the project is copied
        mocked_copy_file.assert_called_once()
        # AND only the project is checked, not the file in it
        mocked_check.assert_awaited_once_with(
            entity_id=self.project_entity.id,
            destination_id=self.second_project.id,
            operation="copy",
            version_number=None,
            exclude_types=[],
            synapse_client=self.syn,
        )

    @pytest.mark.parametrize(
        "permissions, access_requirements",
        [
            ({"canDownload": False}, {"results": []}),
            ({"canDownload": True}, {"results": ["requirement"]}),
        ],
        ids=["no_download_permission", "access_restrictions"],
    )
    def test_skipped_copy_skips_check(self, permissions, access_requirements):
        # GIVEN a file that copy() skips: the user can't download it, or it has
        # access restrictions

        # WHEN I copy it
        with (
            patch(STORAGE_LOCATION_CHECK, new_callable=AsyncMock) as mocked_check,
            patch.object(self.syn, "get", return_value=self.file_ent),
            patch.object(
                self.syn, "restGET", side_effect=[permissions, access_requirements]
            ),
        ):
            copied = synapseutils.copy(
                self.syn,
                self.file_ent,
                destinationId=self.second_project.id,
                skipCopyWikiPage=True,
            )

        # THEN nothing is copied and there is no check
        assert copied == {}
        mocked_check.assert_not_awaited()

    @pytest.mark.parametrize(
        "destination_id, copy_kwargs",
        [
            ("syn3456", {}),
            ("syn2345", {"excludeTypes": ["folder"]}),
        ],
        ids=["destination_is_entity", "invalid_exclude_types"],
    )
    def test_invalid_copy_skips_check(self, destination_id, copy_kwargs):
        # GIVEN a copy that copy() rejects

        # WHEN I copy the file
        with (
            patch(STORAGE_LOCATION_CHECK, new_callable=AsyncMock) as mocked_check,
            patch.object(self.syn, "get", return_value=self.file_ent),
            pytest.raises(ValueError),
        ):
            synapseutils.copy(
                self.syn,
                self.file_ent,
                destinationId=destination_id,
                skipCopyWikiPage=True,
                **copy_kwargs,
            )

        # THEN there is no check
        mocked_check.assert_not_awaited()
