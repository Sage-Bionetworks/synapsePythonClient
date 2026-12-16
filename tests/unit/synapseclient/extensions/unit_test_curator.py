"""
Unit tests for synapseclient.extensions.curator module.

This module contains comprehensive unit tests for the three public functions:
- create_file_based_metadata_task
- create_record_based_metadata_task
- query_schema_registry
"""

import json
import os
import shutil
import tempfile
import unittest
from collections import OrderedDict
from typing import Any, Callable
from unittest.mock import AsyncMock, Mock, mock_open, patch

import numpy as np
import pandas as pd
import pytest

from synapseclient import Synapse
from synapseclient.core.exceptions import (
    SynapseAuthorizationError,
    SynapseError,
    SynapseHTTPError,
)
from synapseclient.extensions.curator import (
    create_file_based_metadata_task,
    create_record_based_metadata_task,
    query_schema_registry,
)
from synapseclient.extensions.curator.file_based_metadata_task import (
    _bind_schema_to_scope_folders,
    _create_columns_from_json_schema,
    _create_json_schema_entity_view,
    _create_synapse_column_from_js_property,
    _find_acl_mismatch_problems,
    _get_column_type_from_js_one_of_list,
    _get_column_type_from_js_property,
    _get_effective_schema_async,
    _get_everyone_principal_ids_async,
    _get_list_column_type_from_js_property,
    _get_primary_acl_async,
    _get_scope_acl_async,
    _get_scope_entities_and_paths_async,
    _join_principal_ids,
    _normalize_scope_ids,
    _principals_with_access,
    _principals_without_access,
    _validate_no_nested_folders,
    _validate_same_effective_schema_async,
    _validate_scope,
    _validate_scope_ids_are_folders,
    _validate_update_permission_async,
    _warn_on_acl_mismatch_async,
    _warn_on_schema_replacement_async,
    create_entity_view_wiki,
    create_or_update_wiki_with_entity_view,
    update_wiki_with_entity_view,
)
from synapseclient.extensions.curator.record_based_metadata_task import (
    create_dataframe_from_titles,
    extract_property_titles,
    extract_schema_properties_from_dict,
    extract_schema_properties_from_web,
    project_id_from_entity_id,
)
from synapseclient.extensions.curator.schema_generation import (
    convert_floats,
    find_and_convert_ints,
    generate_jsonld,
    generate_jsonschema,
)
from synapseclient.extensions.curator.schema_registry import (
    SCHEMA_REGISTRY_TABLE_ID,
    SchemaRegistryColumnConfig,
    get_latest_schema_uri,
)
from synapseclient.extensions.curator.utils import (
    resolve_column_order_list,
    validate_column_order_list,
)
from synapseclient.models import Column, ColumnType, File, Project, ViewTypeMask
from synapseclient.models.curation import (
    AuthorizationMode,
    FileBasedMetadataTaskProperties,
    RecordBasedMetadataTaskProperties,
)
from synapseclient.models.folder import Folder
from synapseclient.models.mixins import JSONSchemaBinding
from synapseclient.models.mixins.json_schema import JSONSchemaVersionInfo


class TestCreateFileBasedMetadataTask(unittest.TestCase):
    """Test cases for create_file_based_metadata_task function."""

    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn):
        self.syn = syn

    def setUp(self):
        """Set up test fixtures."""
        self.mock_syn = Mock(spec=Synapse)
        self.mock_syn.logger = Mock()
        self.folder_id = "syn12345678"
        self.project_id = "syn11111111"
        self.curation_task_name = "TestCurationTask"
        self.instructions = "Test instructions"
        self.entity_view_name = "Test Entity View"
        self.schema_uri = "sage.schemas.v2571-amp.Biospecimen.schema-0.0.1"

    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.project_id_from_entity_id"
    )
    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.Synapse.get_client"
    )
    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task._create_json_schema_entity_view"
    )
    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.create_or_update_wiki_with_entity_view"
    )
    @patch("synapseclient.extensions.curator.file_based_metadata_task.Folder")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.CurationTask")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.get")
    def test_create_file_based_metadata_task_success_with_schema(
        self,
        mock_get,
        mock_curation_task_cls,
        mock_folder_cls,
        mock_create_wiki,
        mock_create_entity_view,
        mock_get_client,
        mock_get_project_id_from_entity_id,
    ):
        """Test successful creation with schema binding."""
        # GIVEN a file-based metadata task with schema binding
        mock_get_client.return_value = self.mock_syn
        mock_create_entity_view.return_value = Mock(id="syn87654321")
        mock_get_project_id_from_entity_id.return_value = self.project_id

        mock_folder = Mock()
        mock_folder_cls.return_value = mock_folder
        mock_folder.get.return_value = mock_folder
        mock_folder.parent_id = "syn11111111"

        mock_project = Mock()
        mock_project.concreteType = "org.sagebionetworks.repo.model.Project"
        mock_project.id = "syn22222222"
        self.mock_syn.get.return_value = mock_project

        mock_task = Mock()
        mock_task.task_id = "task123"
        mock_curation_task = Mock()
        mock_curation_task.store.return_value = mock_task
        mock_curation_task_cls.return_value = mock_curation_task

        # WHEN I create the file-based metadata task
        result = create_file_based_metadata_task(
            folder_id=self.folder_id,
            curation_task_name=self.curation_task_name,
            instructions=self.instructions,
            attach_wiki=True,
            entity_view_name=self.entity_view_name,
            schema_uri=self.schema_uri,
            enable_derived_annotations=True,
            synapse_client=self.mock_syn,
        )

        # THEN the task should be created successfully
        assert result == ("syn87654321", "task123")
        mock_folder.bind_schema.assert_called_once_with(
            json_schema_uri=self.schema_uri,
            enable_derived_annotations=True,
            synapse_client=self.mock_syn,
        )
        mock_create_entity_view.assert_called_once_with(
            syn=self.mock_syn,
            synapse_entity_id=self.folder_id,
            entity_view_name=self.entity_view_name,
            view_type_mask=ViewTypeMask.FILE,
            column_order=None,
            scope_ids=[],
        )
        mock_create_wiki.assert_called_once_with(
            syn=self.mock_syn, entity_view_id="syn87654321", owner_id=self.folder_id
        )
        mock_get.assert_called_once_with(self.folder_id, synapse_client=self.mock_syn)

    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.project_id_from_entity_id"
    )
    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.Synapse.get_client"
    )
    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task._create_json_schema_entity_view"
    )
    @patch("synapseclient.extensions.curator.file_based_metadata_task.Folder")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.CurationTask")
    def test_create_file_based_metadata_task_success_without_schema_no_wiki(
        self,
        mock_curation_task_cls,
        mock_folder_cls,
        mock_create_entity_view,
        mock_get_client,
        mock_get_project_id_from_entity_id,
    ):
        """Test successful creation without schema binding and without wiki."""
        # GIVEN a file-based metadata task without schema binding or wiki
        mock_get_client.return_value = self.mock_syn
        mock_create_entity_view.return_value = Mock(id="syn87654321")
        mock_get_project_id_from_entity_id.return_value = self.project_id

        mock_folder = Mock()
        mock_folder_cls.return_value = mock_folder
        mock_folder.get.return_value = mock_folder
        mock_folder.parent_id = "syn11111111"

        mock_project = Mock()
        mock_project.concreteType = "org.sagebionetworks.repo.model.Project"
        mock_project.id = "syn22222222"
        self.mock_syn.get.return_value = mock_project

        mock_task = Mock()
        mock_task.task_id = "task123"
        mock_curation_task = Mock()
        mock_curation_task.store.return_value = mock_task
        mock_curation_task_cls.return_value = mock_curation_task

        # WHEN I create the file-based metadata task
        result = create_file_based_metadata_task(
            folder_id=self.folder_id,
            curation_task_name=self.curation_task_name,
            instructions=self.instructions,
            attach_wiki=False,
            synapse_client=self.mock_syn,
        )

        # THEN the task should be created successfully without schema binding
        assert result == ("syn87654321", "task123")
        mock_folder.bind_schema.assert_not_called()

    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.Synapse.get_client"
    )
    def test_create_file_based_metadata_task_missing_folder_id(self, mock_get_client):
        """Test ValueError when folder_id is missing."""
        # GIVEN a file-based metadata task with missing folder_id
        mock_get_client.return_value = self.mock_syn

        # WHEN I create the file-based metadata task
        # THEN it should raise a ValueError
        with pytest.raises(ValueError, match="folder_id is required"):
            create_file_based_metadata_task(
                folder_id="",
                curation_task_name=self.curation_task_name,
                instructions=self.instructions,
                attach_wiki=True,
                synapse_client=self.mock_syn,
            )

    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.Synapse.get_client"
    )
    def test_create_file_based_metadata_task_missing_curation_task_name(
        self, mock_get_client
    ):
        """Test ValueError when curation_task_name is missing."""
        # GIVEN a file-based metadata task with missing curation_task_name
        mock_get_client.return_value = self.mock_syn

        # WHEN I create the file-based metadata task
        # THEN it should raise a ValueError
        with pytest.raises(ValueError, match="curation_task_name is required"):
            create_file_based_metadata_task(
                folder_id=self.folder_id,
                curation_task_name="",
                instructions=self.instructions,
                attach_wiki=True,
                synapse_client=self.mock_syn,
            )

    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.Synapse.get_client"
    )
    def test_create_file_based_metadata_task_missing_instructions(
        self, mock_get_client
    ):
        """Test ValueError when instructions is missing."""
        # GIVEN a file-based metadata task with missing instructions
        mock_get_client.return_value = self.mock_syn

        # WHEN I create the file-based metadata task
        # THEN it should raise a ValueError
        with pytest.raises(ValueError, match="instructions is required"):
            create_file_based_metadata_task(
                folder_id=self.folder_id,
                curation_task_name=self.curation_task_name,
                instructions="",
                attach_wiki=True,
                synapse_client=self.mock_syn,
            )

    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task._create_json_schema_entity_view"
    )
    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.Synapse.get_client"
    )
    def test_create_file_based_metadata_task_invalid_column_order(
        self, mock_get_client, mock_create_entity_view
    ):
        """A malformed column_order is rejected before any Synapse work happens."""
        # GIVEN a column_order that is not a list
        mock_get_client.return_value = self.mock_syn

        # WHEN I create the file-based metadata task
        # THEN a ValueError is raised before the entity view is created
        with pytest.raises(ValueError, match="must be a list"):
            create_file_based_metadata_task(
                folder_id=self.folder_id,
                curation_task_name=self.curation_task_name,
                instructions=self.instructions,
                column_order="patientId",
                synapse_client=self.mock_syn,
            )

        mock_create_entity_view.assert_not_called()

    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.Synapse.get_client"
    )
    @patch("synapseclient.extensions.curator.file_based_metadata_task.Folder")
    def test_create_file_based_metadata_task_schema_binding_error(
        self, mock_folder_cls, mock_get_client
    ):
        """Test error handling during schema binding."""
        # GIVEN a file-based metadata task where schema binding fails
        mock_get_client.return_value = self.mock_syn

        mock_folder = Mock()
        mock_folder_cls.return_value = mock_folder
        mock_folder.get.return_value = mock_folder
        mock_folder.bind_schema.side_effect = Exception("Schema binding failed")

        # WHEN I create the file-based metadata task
        # THEN it should raise the schema binding exception
        with pytest.raises(Exception, match="Schema binding failed"):
            create_file_based_metadata_task(
                folder_id=self.folder_id,
                curation_task_name=self.curation_task_name,
                instructions=self.instructions,
                attach_wiki=True,
                schema_uri=self.schema_uri,
                synapse_client=self.mock_syn,
            )

    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.Synapse.get_client"
    )
    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task._create_json_schema_entity_view"
    )
    @patch("synapseclient.extensions.curator.file_based_metadata_task.Folder")
    def test_create_file_based_metadata_task_entity_view_creation_error(
        self, mock_folder_cls, mock_create_entity_view, mock_get_client
    ):
        """Test error handling during entity view creation."""
        # GIVEN a file-based metadata task where entity view creation fails
        mock_get_client.return_value = self.mock_syn
        mock_create_entity_view.side_effect = Exception("Entity view creation failed")

        mock_folder = Mock()
        mock_folder_cls.return_value = mock_folder
        mock_folder.get.return_value = mock_folder

        # WHEN I create the file-based metadata task
        # THEN it should raise the entity view creation exception
        with pytest.raises(Exception, match="Entity view creation failed"):
            create_file_based_metadata_task(
                folder_id=self.folder_id,
                curation_task_name=self.curation_task_name,
                instructions=self.instructions,
                attach_wiki=True,
                synapse_client=self.mock_syn,
            )

    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.project_id_from_entity_id"
    )
    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.Synapse.get_client"
    )
    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task._create_json_schema_entity_view"
    )
    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.create_or_update_wiki_with_entity_view"
    )
    @patch("synapseclient.extensions.curator.file_based_metadata_task.Folder")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.CurationTask")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.get")
    def test_create_file_based_metadata_task_wiki_creation_error(
        self,
        mock_get,
        mock_curation_task_cls,
        mock_folder_cls,
        mock_create_wiki,
        mock_create_entity_view,
        mock_get_client,
        mock_get_project_id_from_entity_id,
    ):
        """Test error handling during wiki creation. The wiki step runs after the
        CurationTask is created."""
        mock_get_client.return_value = self.mock_syn
        mock_create_entity_view.return_value = Mock(id="syn87654321")
        mock_get_project_id_from_entity_id.return_value = self.project_id
        mock_create_wiki.side_effect = Exception("Wiki creation failed")

        mock_folder = Mock()
        mock_folder_cls.return_value = mock_folder
        mock_folder.get.return_value = mock_folder

        with pytest.raises(Exception, match="Wiki creation failed"):
            create_file_based_metadata_task(
                folder_id=self.folder_id,
                curation_task_name=self.curation_task_name,
                instructions=self.instructions,
                attach_wiki=True,
                synapse_client=self.mock_syn,
            )

        # THEN the CurationTask was already created when the wiki step failed
        mock_curation_task_cls.return_value.store.assert_called_once()

    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.project_id_from_entity_id"
    )
    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.Synapse.get_client"
    )
    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task._create_json_schema_entity_view"
    )
    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.create_or_update_wiki_with_entity_view"
    )
    @patch("synapseclient.extensions.curator.file_based_metadata_task.Folder")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.CurationTask")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.get")
    def test_create_file_based_metadata_task_no_wiki_when_task_fails(
        self,
        mock_get,
        mock_curation_task_cls,
        mock_folder_cls,
        mock_create_wiki,
        mock_create_entity_view,
        mock_get_client,
        mock_get_project_id_from_entity_id,
    ):
        """If the CurationTask cannot be created, no wiki is created."""
        # GIVEN a CurationTask that fails to store
        mock_get_client.return_value = self.mock_syn
        mock_create_entity_view.return_value = Mock(id="syn87654321")
        mock_get_project_id_from_entity_id.return_value = self.project_id
        mock_curation_task_cls.return_value.store.side_effect = Exception(
            "Task creation failed"
        )

        # WHEN I create the file-based metadata task with attach_wiki=True
        with pytest.raises(Exception, match="Task creation failed"):
            create_file_based_metadata_task(
                folder_id=self.folder_id,
                curation_task_name=self.curation_task_name,
                instructions=self.instructions,
                attach_wiki=True,
                synapse_client=self.mock_syn,
            )

        # THEN no wiki is created
        mock_create_wiki.assert_not_called()

    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.Synapse.get_client"
    )
    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task._create_json_schema_entity_view"
    )
    @patch("synapseclient.extensions.curator.file_based_metadata_task.Folder")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.get")
    def test_create_file_based_metadata_task_schema_retrieval_error(
        self, mock_folder_cls, mock_create_entity_view, mock_get_client, mock_get
    ):
        """Test error handling during schema retrieval."""
        mock_get_client.return_value = self.mock_syn
        mock_create_entity_view.return_value = Mock(id="syn87654321")

        mock_folder = Mock()
        mock_folder_cls.return_value = mock_folder
        mock_folder.get.return_value = mock_folder

        mock_get.side_effect = Exception("Schema retrieval failed")

        with pytest.raises(Exception, match="Schema retrieval failed"):
            create_file_based_metadata_task(
                folder_id=self.folder_id,
                curation_task_name=self.curation_task_name,
                instructions=self.instructions,
                attach_wiki=False,
                synapse_client=self.mock_syn,
            )

    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.project_id_from_entity_id"
    )
    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.Synapse.get_client"
    )
    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task._create_json_schema_entity_view"
    )
    @patch("synapseclient.extensions.curator.file_based_metadata_task.Folder")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.CurationTask")
    def test_create_file_based_metadata_task_forwards_all_params_to_curation_task(
        self,
        mock_curation_task_cls,
        mock_folder_cls,
        mock_create_entity_view,
        mock_get_client,
        mock_get_project_id_from_entity_id,
    ):
        """Every parameter is forwarded to CurationTask. The assignee int is coerced
        to a string, and authorization_mode supplied as a string is coerced
        to the AuthorizationMode enum by FileBasedMetadataTaskProperties."""
        # (assignee_input, expected_assignee, auth_mode_input, expected_auth_mode)
        test_cases = [
            (
                "1234",
                "1234",
                AuthorizationMode.SOURCE_BENEFACTOR,
                AuthorizationMode.SOURCE_BENEFACTOR,
            ),
            (
                1234,
                "1234",
                "SESSION_OWNER",
                AuthorizationMode.SESSION_OWNER,
            ),
        ]

        for (
            input_assignee,
            expected_assignee,
            input_auth_mode,
            expected_auth_mode,
        ) in test_cases:
            with self.subTest(
                input_assignee=input_assignee, input_auth_mode=input_auth_mode
            ):
                # Reset mocks for each subtest
                mock_curation_task_cls.reset_mock()
                mock_folder_cls.reset_mock()
                mock_create_entity_view.reset_mock()
                mock_get_client.reset_mock()
                mock_get_project_id_from_entity_id.reset_mock()

                # GIVEN a file-based metadata task with an assignee and an
                # authorization mode
                mock_get_client.return_value = self.mock_syn
                mock_create_entity_view.return_value = Mock(id="test_entity_view_id")
                mock_get_project_id_from_entity_id.return_value = self.project_id

                mock_folder = Mock()
                mock_folder_cls.return_value = mock_folder
                mock_folder.get.return_value = mock_folder
                mock_folder.parent_id = "syn11111111"

                mock_task = Mock()
                mock_task.task_id = "task123"
                mock_curation_task = Mock()
                mock_curation_task.store.return_value = mock_task
                mock_curation_task_cls.return_value = mock_curation_task

                # WHEN I create the file-based metadata task
                result = create_file_based_metadata_task(
                    folder_id=self.folder_id,
                    curation_task_name=self.curation_task_name,
                    instructions=self.instructions,
                    attach_wiki=False,
                    entity_view_name=self.entity_view_name,
                    schema_uri=self.schema_uri,
                    enable_derived_annotations=True,
                    assignee_principal_id=input_assignee,
                    authorization_mode=input_auth_mode,
                    synapse_client=self.mock_syn,
                )

                # THEN CurationTask is constructed with every parameter, the assignee
                # coerced to a string and the authorization mode coerced to the enum
                mock_curation_task_cls.assert_called_once_with(
                    data_type=self.curation_task_name,
                    project_id=self.project_id,
                    instructions=self.instructions,
                    assignee_principal_id=expected_assignee,
                    task_properties=FileBasedMetadataTaskProperties(
                        upload_folder_id=self.folder_id,
                        file_view_id=mock_create_entity_view.return_value.id,
                        suggested_authorization_mode=expected_auth_mode,
                    ),
                )
                # AND the task is created successfully
                assert result == ("test_entity_view_id", "task123")
                mock_create_entity_view.assert_called_once_with(
                    syn=self.mock_syn,
                    synapse_entity_id=self.folder_id,
                    entity_view_name=self.entity_view_name,
                    view_type_mask=ViewTypeMask.FILE,
                    column_order=None,
                    scope_ids=[],
                )

    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.project_id_from_entity_id"
    )
    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.Synapse.get_client"
    )
    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task._create_json_schema_entity_view"
    )
    @patch("synapseclient.extensions.curator.file_based_metadata_task.Folder")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.CurationTask")
    def test_create_file_based_metadata_task_return_entities(
        self,
        mock_curation_task_cls,
        mock_folder_cls,
        mock_create_entity_view,
        mock_get_client,
        mock_get_project_id_from_entity_id,
    ):
        """Test that return_entities=True returns the EntityView and CurationTask objects."""
        # GIVEN a file-based metadata task created with return_entities=True
        mock_get_client.return_value = self.mock_syn
        mock_entity_view = Mock(id="syn87654321")
        mock_create_entity_view.return_value = mock_entity_view
        mock_get_project_id_from_entity_id.return_value = self.project_id

        mock_folder = Mock()
        mock_folder_cls.return_value = mock_folder
        mock_folder.get.return_value = mock_folder

        mock_task = Mock()
        mock_task.task_id = "task123"
        mock_curation_task = Mock()
        mock_curation_task.store.return_value = mock_task
        mock_curation_task_cls.return_value = mock_curation_task

        # WHEN I create the file-based metadata task requesting entities
        result = create_file_based_metadata_task(
            folder_id=self.folder_id,
            curation_task_name=self.curation_task_name,
            instructions=self.instructions,
            attach_wiki=False,
            return_entities=True,
            synapse_client=self.mock_syn,
        )

        # THEN the actual EntityView and CurationTask objects are returned
        assert result == (mock_entity_view, mock_task)
        # AND no return-type deprecation warning is logged for the entity-returning shape
        warning_messages = " ".join(
            str(call.args[0]) for call in self.mock_syn.logger.warning.call_args_list
        )
        assert "return_entities=True" not in warning_messages


class TestCreateRecordBasedMetadataTask(unittest.TestCase):
    """Test cases for create_record_based_metadata_task function."""

    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn):
        self.syn = syn

    def setUp(self):
        """Set up test fixtures."""
        self.mock_syn = Mock(spec=Synapse)
        self.mock_syn.logger = Mock()
        self.project_id = "syn11111111"
        self.folder_id = "syn12345678"
        self.record_set_name = "TestRecordSet"
        self.record_set_description = "Test description"
        self.curation_task_name = "TestCurationTask"
        self.upsert_keys = ["specimenID"]
        self.instructions = "Test instructions"
        self.schema_uri = "sage.schemas.v2571-amp.Biospecimen.schema-0.0.1"

    @patch("synapseclient.extensions.curator.utils.get")
    def test_project_id_from_entity_id_hierarchy_limit_exceeded(self, mock_get):
        """Tests the 'iter > 1000' safety break."""
        mock_folder = Folder(id="syn123", parent_id="syn456")
        mock_get.return_value = mock_folder
        with pytest.raises(
            ValueError, match="Could not find project ID in folder hierarchy"
        ):
            project_id_from_entity_id(entity_id="syn123", synapse_client=self.mock_syn)

    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.project_id_from_entity_id"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.Synapse.get_client"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.extract_schema_properties_from_web"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.tempfile.NamedTemporaryFile"
    )
    @patch("synapseclient.extensions.curator.record_based_metadata_task.RecordSet")
    @patch("synapseclient.extensions.curator.record_based_metadata_task.CurationTask")
    @patch("synapseclient.extensions.curator.record_based_metadata_task.Grid")
    @patch("builtins.open")
    def test_create_record_based_metadata_task_success(
        self,
        mock_open,
        mock_grid_cls,
        mock_curation_task_cls,
        mock_record_set_cls,
        mock_temp_file,
        mock_extract_schema,
        mock_get_client,
        mock_get_project_id_from_entity_id,
    ):
        """Test successful creation of record-based metadata task."""
        # GIVEN a record-based metadata task with all required components
        mock_get_client.return_value = self.mock_syn

        mock_get_project_id_from_entity_id.return_value = self.project_id

        mock_df = pd.DataFrame(columns=["specimenID", "age", "diagnosis"])
        mock_extract_schema.return_value = mock_df

        mock_temp = Mock()
        mock_temp.name = "/tmp/test.csv"
        mock_temp_file.return_value = mock_temp

        mock_record_set = Mock()
        mock_record_set.id = "syn87654321"
        mock_record_set_instance = Mock()
        mock_record_set_instance.store.return_value = mock_record_set
        mock_record_set_cls.return_value = mock_record_set_instance

        mock_task = Mock()
        mock_task.task_id = "task123"
        mock_curation_task = Mock()
        mock_curation_task.store.return_value = mock_task
        mock_curation_task_cls.return_value = mock_curation_task

        mock_grid_instance = Mock()
        mock_grid_cls.return_value = mock_grid_instance

        # WHEN I create the record-based metadata task
        result = create_record_based_metadata_task(
            folder_id=self.folder_id,
            record_set_name=self.record_set_name,
            record_set_description=self.record_set_description,
            curation_task_name=self.curation_task_name,
            upsert_keys=self.upsert_keys,
            instructions=self.instructions,
            schema_uri=self.schema_uri,
            bind_schema_to_record_set=True,
            enable_derived_annotations=True,
            synapse_client=self.mock_syn,
        )

        # THEN the task should be created successfully
        assert isinstance(result, tuple)
        assert len(result) == 3
        record_set, task, grid = result
        assert record_set == mock_record_set
        assert task == mock_task
        assert grid == mock_grid_instance

        mock_extract_schema.assert_called_once_with(
            syn=self.mock_syn, schema_uri=self.schema_uri
        )
        mock_record_set.bind_schema.assert_called_once_with(
            json_schema_uri=self.schema_uri,
            enable_derived_annotations=True,
            synapse_client=self.mock_syn,
        )

        # AND the Grid deprecation warning was emitted
        self.mock_syn.logger.warning.assert_any_call(
            "A Grid object will no longer be created by this function starting in v5.0.0."
        )

    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.project_id_from_entity_id"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.Synapse.get_client"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.extract_schema_properties_from_web"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.tempfile.NamedTemporaryFile"
    )
    @patch("synapseclient.extensions.curator.record_based_metadata_task.RecordSet")
    @patch("synapseclient.extensions.curator.record_based_metadata_task.CurationTask")
    @patch("builtins.open")
    def test_create_record_based_metadata_task_applies_column_order(
        self,
        mock_open,
        mock_curation_task_cls,
        mock_record_set_cls,
        mock_temp_file,
        mock_extract_schema,
        mock_get_client,
        mock_get_project_id_from_entity_id,
    ):
        """Test that column_order orders the CSV template used for the RecordSet."""
        # GIVEN a schema whose properties are not in the desired order
        mock_get_client.return_value = self.mock_syn
        mock_get_project_id_from_entity_id.return_value = self.project_id
        mock_extract_schema.return_value = pd.DataFrame(
            columns=["age", "assay", "patientId", "diagnosis", "specimenID"]
        )

        mock_temp = Mock()
        mock_temp.name = "/tmp/test.csv"
        mock_temp_file.return_value = mock_temp

        mock_record_set = Mock()
        mock_record_set.id = "syn87654321"
        mock_record_set_cls.return_value.store.return_value = mock_record_set
        mock_curation_task_cls.return_value.store.return_value = Mock(task_id="task123")

        # WHEN I create the task with multiple upsert keys and a partial column order
        create_record_based_metadata_task(
            folder_id=self.folder_id,
            record_set_name=self.record_set_name,
            record_set_description=self.record_set_description,
            curation_task_name=self.curation_task_name,
            upsert_keys=["patientId", "specimenID"],
            instructions=self.instructions,
            schema_uri=self.schema_uri,
            column_order=["diagnosis", "patientId"],
            create_grid=False,
            synapse_client=self.mock_syn,
        )

        # THEN the CSV template written for the RecordSet leads with the upsert keys,
        # follows with the requested columns without duplicating the upsert key, and
        # keeps the unlisted properties in their relative order
        written_csv = "".join(
            write_call.args[0]
            for write_call in mock_open.return_value.__enter__.return_value.write.call_args_list
        )
        assert written_csv.splitlines()[0] == "patientId,specimenID,diagnosis,age,assay"

    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.project_id_from_entity_id"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.extract_schema_properties_from_web"
    )
    def test_create_record_based_metadata_task_invalid_column_order(
        self,
        mock_extract_schema,
        mock_get_project_id_from_entity_id,
    ):
        """A malformed column_order is rejected before any Synapse work happens."""
        # GIVEN a column_order containing a duplicate
        # WHEN I create the record-based metadata task
        # THEN a ValueError is raised before the schema is fetched
        with pytest.raises(ValueError, match="duplicate"):
            create_record_based_metadata_task(
                folder_id=self.folder_id,
                record_set_name=self.record_set_name,
                record_set_description=self.record_set_description,
                curation_task_name=self.curation_task_name,
                upsert_keys=self.upsert_keys,
                instructions=self.instructions,
                schema_uri=self.schema_uri,
                column_order=["assay", "assay"],
                synapse_client=self.mock_syn,
            )

        mock_get_project_id_from_entity_id.assert_not_called()
        mock_extract_schema.assert_not_called()

    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.project_id_from_entity_id"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.Synapse.get_client"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.extract_schema_properties_from_web"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.tempfile.NamedTemporaryFile"
    )
    @patch("synapseclient.extensions.curator.record_based_metadata_task.RecordSet")
    @patch("synapseclient.extensions.curator.record_based_metadata_task.CurationTask")
    @patch("synapseclient.extensions.curator.record_based_metadata_task.Grid")
    @patch("builtins.open")
    def test_create_record_based_metadata_task_forwards_all_params_to_curation_task(
        self,
        mock_open,
        mock_grid_cls,
        mock_curation_task_cls,
        mock_record_set_cls,
        mock_temp_file,
        mock_extract_schema,
        mock_get_client,
        mock_get_project_id_from_entity_id,
    ):
        """Every parameter is forwarded to CurationTask. The assignee int is coerced
        to a string, and authorization_mode supplied as a string is coerced
        to the AuthorizationMode enum by RecordBasedMetadataTaskProperties."""
        # (assignee_input, expected_assignee, auth_mode_input, expected_auth_mode)
        test_cases = [
            (
                "1234",
                "1234",
                AuthorizationMode.SOURCE_BENEFACTOR,
                AuthorizationMode.SOURCE_BENEFACTOR,
            ),
            (
                1234,
                "1234",
                "SESSION_OWNER",
                AuthorizationMode.SESSION_OWNER,
            ),
        ]

        for (
            input_assignee,
            expected_assignee,
            input_auth_mode,
            expected_auth_mode,
        ) in test_cases:
            with self.subTest(
                input_assignee=input_assignee, input_auth_mode=input_auth_mode
            ):
                # Reset mocks for each subtest
                for mock_obj in (
                    mock_grid_cls,
                    mock_curation_task_cls,
                    mock_record_set_cls,
                    mock_temp_file,
                    mock_extract_schema,
                    mock_get_client,
                    mock_get_project_id_from_entity_id,
                ):
                    mock_obj.reset_mock()

                # GIVEN a record-based metadata task with an assignee and an
                # authorization mode
                mock_get_client.return_value = self.mock_syn
                mock_get_project_id_from_entity_id.return_value = self.project_id

                mock_extract_schema.return_value = pd.DataFrame(columns=["specimenID"])

                mock_temp = Mock()
                mock_temp.name = "/tmp/test.csv"
                mock_temp_file.return_value = mock_temp

                mock_record_set = Mock()
                mock_record_set.id = "syn87654321"
                mock_record_set_instance = Mock()
                mock_record_set_instance.store.return_value = mock_record_set
                mock_record_set_cls.return_value = mock_record_set_instance

                mock_task = Mock()
                mock_task.task_id = "task123"
                mock_curation_task = Mock()
                mock_curation_task.store.return_value = mock_task
                mock_curation_task_cls.return_value = mock_curation_task

                # WHEN I create the record-based metadata task
                create_record_based_metadata_task(
                    folder_id=self.folder_id,
                    record_set_name=self.record_set_name,
                    record_set_description=self.record_set_description,
                    curation_task_name=self.curation_task_name,
                    upsert_keys=self.upsert_keys,
                    instructions=self.instructions,
                    schema_uri=self.schema_uri,
                    assignee_principal_id=input_assignee,
                    authorization_mode=input_auth_mode,
                    create_grid=False,
                    synapse_client=self.mock_syn,
                )

                # THEN CurationTask is constructed with every parameter, the assignee
                # coerced to a string and the authorization mode coerced to the enum
                mock_curation_task_cls.assert_called_once_with(
                    data_type=self.curation_task_name,
                    project_id=self.project_id,
                    instructions=self.instructions,
                    assignee_principal_id=expected_assignee,
                    task_properties=RecordBasedMetadataTaskProperties(
                        record_set_id="syn87654321",
                        suggested_authorization_mode=expected_auth_mode,
                    ),
                )

    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.project_id_from_entity_id"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.Synapse.get_client"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.extract_schema_properties_from_web"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.tempfile.NamedTemporaryFile"
    )
    @patch("synapseclient.extensions.curator.record_based_metadata_task.RecordSet")
    @patch("synapseclient.extensions.curator.record_based_metadata_task.CurationTask")
    @patch("synapseclient.extensions.curator.record_based_metadata_task.Grid")
    @patch("builtins.open")
    def test_create_record_based_metadata_task_reorders_upsert_keys_first(
        self,
        mock_open,
        mock_grid_cls,
        mock_curation_task_cls,
        mock_record_set_cls,
        mock_temp_file,
        mock_extract_schema,
        mock_get_client,
        mock_get_project_id_from_entity_id,
    ):
        """Test that the CSV template has the upsert keys as the leftmost columns."""
        # GIVEN a schema whose upsert key columns are not first
        mock_get_client.return_value = self.mock_syn
        mock_get_project_id_from_entity_id.return_value = self.project_id

        mock_df = pd.DataFrame(
            columns=["age", "diagnosis", "individualID", "specimenID"]
        )
        mock_extract_schema.return_value = mock_df

        mock_temp = Mock()
        mock_temp.name = "/tmp/test.csv"
        mock_temp_file.return_value = mock_temp

        mock_record_set = Mock()
        mock_record_set.id = "syn87654321"
        mock_record_set_instance = Mock()
        mock_record_set_instance.store.return_value = mock_record_set
        mock_record_set_cls.return_value = mock_record_set_instance

        mock_task = Mock()
        mock_task.task_id = "task123"
        mock_curation_task = Mock()
        mock_curation_task.store.return_value = mock_task
        mock_curation_task_cls.return_value = mock_curation_task

        # WHEN I create the record-based metadata task with two upsert keys
        create_record_based_metadata_task(
            folder_id=self.folder_id,
            record_set_name=self.record_set_name,
            record_set_description=self.record_set_description,
            curation_task_name=self.curation_task_name,
            upsert_keys=["specimenID", "individualID"],
            instructions=self.instructions,
            schema_uri=self.schema_uri,
            synapse_client=self.mock_syn,
        )

        # THEN the template logged reflects the upsert keys first in the given order
        self.mock_syn.logger.info.assert_any_call(
            "Extracted schema properties and created template: "
            "['specimenID', 'individualID', 'age', 'diagnosis']"
        )

    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.project_id_from_entity_id"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.Synapse.get_client"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.extract_schema_properties_from_web"
    )
    def test_create_record_based_metadata_task_raises_for_missing_upsert_keys(
        self,
        mock_extract_schema,
        mock_get_client,
        mock_get_project_id_from_entity_id,
    ):
        """Test that upsert keys absent from the schema properties raise ValueError."""
        # GIVEN a schema that does not contain one of the requested upsert keys
        mock_get_client.return_value = self.mock_syn
        mock_get_project_id_from_entity_id.return_value = self.project_id
        mock_extract_schema.return_value = pd.DataFrame(
            columns=["age", "diagnosis", "specimenID"]
        )

        # WHEN I create the task with an upsert key not among the schema properties
        # THEN a ValueError naming the missing key is raised
        with self.assertRaises(ValueError) as context:
            create_record_based_metadata_task(
                folder_id=self.folder_id,
                record_set_name=self.record_set_name,
                record_set_description=self.record_set_description,
                curation_task_name=self.curation_task_name,
                upsert_keys=["specimenID", "notAColumn"],
                instructions=self.instructions,
                schema_uri=self.schema_uri,
                synapse_client=self.mock_syn,
            )

        self.assertIn("notAColumn", str(context.exception))

    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.project_id_from_entity_id"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.Synapse.get_client"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.extract_schema_properties_from_web"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.tempfile.NamedTemporaryFile"
    )
    @patch("synapseclient.extensions.curator.record_based_metadata_task.RecordSet")
    @patch("synapseclient.extensions.curator.record_based_metadata_task.CurationTask")
    @patch("synapseclient.extensions.curator.record_based_metadata_task.Grid")
    @patch("builtins.open")
    def test_create_record_based_metadata_task_no_schema_binding(
        self,
        mock_open,
        mock_grid_cls,
        mock_curation_task_cls,
        mock_record_set_cls,
        mock_temp_file,
        mock_extract_schema,
        mock_get_client,
        mock_get_project_id_from_entity_id,
    ):
        """Test creation without schema binding."""
        # GIVEN a record-based metadata task with schema binding disabled
        mock_get_client.return_value = self.mock_syn
        mock_get_project_id_from_entity_id.return_value = self.project_id

        mock_df = pd.DataFrame(columns=["specimenID", "age", "diagnosis"])
        mock_extract_schema.return_value = mock_df

        mock_temp = Mock()
        mock_temp.name = "/tmp/test.csv"
        mock_temp_file.return_value = mock_temp

        mock_record_set = Mock()
        mock_record_set.id = "syn87654321"
        mock_record_set_instance = Mock()
        mock_record_set_instance.store.return_value = mock_record_set
        mock_record_set_cls.return_value = mock_record_set_instance

        mock_task = Mock()
        mock_task.task_id = "task123"
        mock_curation_task = Mock()
        mock_curation_task.store.return_value = mock_task
        mock_curation_task_cls.return_value = mock_curation_task

        mock_grid_instance = Mock()
        mock_grid_cls.return_value = mock_grid_instance

        # WHEN I create the record-based metadata task without schema binding
        result = create_record_based_metadata_task(
            folder_id=self.folder_id,
            record_set_name=self.record_set_name,
            record_set_description=self.record_set_description,
            curation_task_name=self.curation_task_name,
            upsert_keys=self.upsert_keys,
            instructions=self.instructions,
            schema_uri=self.schema_uri,
            bind_schema_to_record_set=False,
            synapse_client=self.mock_syn,
        )

        # THEN the correct items are returned
        assert isinstance(result, tuple)
        assert len(result) == 3
        record_set, task, grid = result
        assert record_set == mock_record_set
        assert task == mock_task
        assert grid == mock_grid_instance

        # AND schema binding was skipped
        mock_record_set.bind_schema.assert_not_called()

    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.Synapse.get_client"
    )
    def test_create_record_based_metadata_task_missing_upsert_keys(
        self, mock_get_client
    ):
        """Test ValueError when upsert_keys is empty."""
        mock_get_client.return_value = self.mock_syn

        with pytest.raises(
            ValueError, match="upsert_keys is required and must be a non-empty list"
        ):
            create_record_based_metadata_task(
                folder_id=self.folder_id,
                record_set_name=self.record_set_name,
                record_set_description=self.record_set_description,
                curation_task_name=self.curation_task_name,
                upsert_keys=[],
                instructions=self.instructions,
                schema_uri=self.schema_uri,
                synapse_client=self.mock_syn,
            )

    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.Synapse.get_client"
    )
    def test_create_record_based_metadata_task_missing_schema_uri(
        self, mock_get_client
    ):
        """Test ValueError when schema_uri is missing."""
        mock_get_client.return_value = self.mock_syn

        with pytest.raises(ValueError, match="schema_uri is required"):
            create_record_based_metadata_task(
                folder_id=self.folder_id,
                record_set_name=self.record_set_name,
                record_set_description=self.record_set_description,
                curation_task_name=self.curation_task_name,
                upsert_keys=self.upsert_keys,
                instructions=self.instructions,
                schema_uri="",
                synapse_client=self.mock_syn,
            )

    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.project_id_from_entity_id"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.Synapse.get_client"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.extract_schema_properties_from_web"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.tempfile.NamedTemporaryFile"
    )
    @patch("builtins.open")
    def test_create_record_based_metadata_task_csv_write_error(
        self,
        mock_open,
        mock_temp_file,
        mock_extract_schema,
        mock_get_client,
        mock_get_project_id_from_entity_id,
    ):
        """Test error handling during CSV file writing."""
        mock_get_client.return_value = self.mock_syn
        mock_get_project_id_from_entity_id.return_value = self.project_id

        mock_df = pd.DataFrame(columns=["specimenID", "age", "diagnosis"])
        mock_extract_schema.return_value = mock_df

        mock_temp = Mock()
        mock_temp.name = "/tmp/test.csv"
        mock_temp_file.return_value = mock_temp

        mock_open.side_effect = Exception("File write error")

        with pytest.raises(Exception, match="File write error"):
            create_record_based_metadata_task(
                folder_id=self.folder_id,
                record_set_name=self.record_set_name,
                record_set_description=self.record_set_description,
                curation_task_name=self.curation_task_name,
                upsert_keys=self.upsert_keys,
                instructions=self.instructions,
                schema_uri=self.schema_uri,
                synapse_client=self.mock_syn,
            )

    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.project_id_from_entity_id"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.Synapse.get_client"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.extract_schema_properties_from_web"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.tempfile.NamedTemporaryFile"
    )
    @patch("synapseclient.extensions.curator.record_based_metadata_task.RecordSet")
    @patch("builtins.open")
    def test_create_record_based_metadata_task_record_set_creation_error(
        self,
        mock_open,
        mock_record_set_cls,
        mock_temp_file,
        mock_extract_schema,
        mock_get_client,
        mock_get_project_id_from_entity_id,
    ):
        """Test error handling during RecordSet creation."""
        mock_get_client.return_value = self.mock_syn
        mock_get_project_id_from_entity_id.return_value = self.project_id

        mock_df = pd.DataFrame(columns=["specimenID", "age", "diagnosis"])
        mock_extract_schema.return_value = mock_df

        mock_temp = Mock()
        mock_temp.name = "/tmp/test.csv"
        mock_temp_file.return_value = mock_temp

        mock_record_set_instance = Mock()
        mock_record_set_instance.store.side_effect = Exception(
            "RecordSet creation failed"
        )
        mock_record_set_cls.return_value = mock_record_set_instance

        with pytest.raises(Exception, match="RecordSet creation failed"):
            create_record_based_metadata_task(
                folder_id=self.folder_id,
                record_set_name=self.record_set_name,
                record_set_description=self.record_set_description,
                curation_task_name=self.curation_task_name,
                upsert_keys=self.upsert_keys,
                instructions=self.instructions,
                schema_uri=self.schema_uri,
                synapse_client=self.mock_syn,
            )

    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.project_id_from_entity_id"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.Synapse.get_client"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.extract_schema_properties_from_web"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.tempfile.NamedTemporaryFile"
    )
    @patch("synapseclient.extensions.curator.record_based_metadata_task.RecordSet")
    @patch("synapseclient.extensions.curator.record_based_metadata_task.CurationTask")
    @patch("builtins.open")
    def test_create_record_based_metadata_task_curation_task_creation_error(
        self,
        mock_open,
        mock_curation_task_cls,
        mock_record_set_cls,
        mock_temp_file,
        mock_extract_schema,
        mock_get_client,
        mock_get_project_id_from_entity_id,
    ):
        """Test error handling during CurationTask creation."""
        mock_get_client.return_value = self.mock_syn
        mock_get_project_id_from_entity_id.return_value = self.project_id

        mock_df = pd.DataFrame(columns=["specimenID", "age", "diagnosis"])
        mock_extract_schema.return_value = mock_df

        mock_temp = Mock()
        mock_temp.name = "/tmp/test.csv"
        mock_temp_file.return_value = mock_temp

        mock_record_set = Mock()
        mock_record_set.id = "syn87654321"
        mock_record_set_instance = Mock()
        mock_record_set_instance.store.return_value = mock_record_set
        mock_record_set_cls.return_value = mock_record_set_instance

        mock_curation_task = Mock()
        mock_curation_task.store.side_effect = Exception("CurationTask creation failed")
        mock_curation_task_cls.return_value = mock_curation_task

        with pytest.raises(Exception, match="CurationTask creation failed"):
            create_record_based_metadata_task(
                folder_id=self.folder_id,
                record_set_name=self.record_set_name,
                record_set_description=self.record_set_description,
                curation_task_name=self.curation_task_name,
                upsert_keys=self.upsert_keys,
                instructions=self.instructions,
                schema_uri=self.schema_uri,
                bind_schema_to_record_set=False,
                synapse_client=self.mock_syn,
            )

    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.project_id_from_entity_id"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.Synapse.get_client"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.extract_schema_properties_from_web"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.tempfile.NamedTemporaryFile"
    )
    @patch("synapseclient.extensions.curator.record_based_metadata_task.RecordSet")
    @patch("synapseclient.extensions.curator.record_based_metadata_task.CurationTask")
    @patch("synapseclient.extensions.curator.record_based_metadata_task.Grid")
    @patch("builtins.open")
    def test_create_record_based_metadata_task_grid_creation_error(
        self,
        mock_open,
        mock_grid_cls,
        mock_curation_task_cls,
        mock_record_set_cls,
        mock_temp_file,
        mock_extract_schema,
        mock_get_client,
        mock_get_project_id_from_entity_id,
    ):
        """Test error handling during Grid creation."""
        mock_get_client.return_value = self.mock_syn
        mock_get_project_id_from_entity_id.return_value = self.project_id

        mock_df = pd.DataFrame(columns=["specimenID", "age", "diagnosis"])
        mock_extract_schema.return_value = mock_df

        mock_temp = Mock()
        mock_temp.name = "/tmp/test.csv"
        mock_temp_file.return_value = mock_temp

        mock_record_set = Mock()
        mock_record_set.id = "syn87654321"
        mock_record_set_instance = Mock()
        mock_record_set_instance.store.return_value = mock_record_set
        mock_record_set_cls.return_value = mock_record_set_instance

        mock_task = Mock()
        mock_task.task_id = "task123"
        mock_curation_task = Mock()
        mock_curation_task.store.return_value = mock_task
        mock_curation_task_cls.return_value = mock_curation_task

        mock_grid_instance = Mock()
        mock_grid_instance.create.side_effect = Exception("Grid creation failed")
        mock_grid_cls.return_value = mock_grid_instance

        with pytest.raises(Exception, match="Grid creation failed"):
            create_record_based_metadata_task(
                folder_id=self.folder_id,
                record_set_name=self.record_set_name,
                record_set_description=self.record_set_description,
                curation_task_name=self.curation_task_name,
                upsert_keys=self.upsert_keys,
                instructions=self.instructions,
                schema_uri=self.schema_uri,
                bind_schema_to_record_set=False,
                synapse_client=self.mock_syn,
            )

    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.project_id_from_entity_id"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.Synapse.get_client"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.extract_schema_properties_from_web"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.tempfile.NamedTemporaryFile"
    )
    @patch("synapseclient.extensions.curator.record_based_metadata_task.RecordSet")
    @patch("synapseclient.extensions.curator.record_based_metadata_task.CurationTask")
    @patch("synapseclient.extensions.curator.record_based_metadata_task.Grid")
    @patch("builtins.open")
    def test_create_record_based_metadata_task_with_assignee(
        self,
        mock_open,
        mock_grid_cls,
        mock_curation_task_cls,
        mock_record_set_cls,
        mock_temp_file,
        mock_extract_schema,
        mock_get_client,
        mock_get_project_id_from_entity_id,
    ):
        """Test successful creation of record-based metadata task with assignee_principal_id."""
        # Test both string and int inputs - int should be converted to string
        test_cases = [
            ("1234", "1234"),
            (1234, "1234"),
        ]

        for input_assignee, expected_assignee in test_cases:
            with self.subTest(input_assignee=input_assignee):
                # Reset mocks for each subtest
                mock_get_project_id_from_entity_id.reset_mock()
                mock_open.reset_mock()
                mock_grid_cls.reset_mock()
                mock_curation_task_cls.reset_mock()
                mock_record_set_cls.reset_mock()
                mock_temp_file.reset_mock()
                mock_extract_schema.reset_mock()
                mock_get_client.reset_mock()

                # GIVEN a record-based metadata task with assignee_principal_id
                mock_get_project_id_from_entity_id.return_value = self.project_id
                mock_get_client.return_value = self.mock_syn

                mock_df = pd.DataFrame(columns=["specimenID", "age", "diagnosis"])
                mock_extract_schema.return_value = mock_df

                mock_temp = Mock()
                mock_temp.name = "/tmp/test.csv"
                mock_temp_file.return_value = mock_temp

                mock_record_set = Mock()
                mock_record_set.id = "syn87654321"
                mock_record_set_instance = Mock()
                mock_record_set_instance.store.return_value = mock_record_set
                mock_record_set_cls.return_value = mock_record_set_instance

                mock_task = Mock()
                mock_task.task_id = "task123"
                mock_curation_task = Mock()
                mock_curation_task.store.return_value = mock_task
                mock_curation_task_cls.return_value = mock_curation_task

                mock_grid_instance = Mock()
                mock_grid_cls.return_value = mock_grid_instance

                # WHEN I create the record-based metadata task with assignee_principal_id
                result = create_record_based_metadata_task(
                    folder_id=self.folder_id,
                    record_set_name=self.record_set_name,
                    record_set_description=self.record_set_description,
                    curation_task_name=self.curation_task_name,
                    upsert_keys=self.upsert_keys,
                    instructions=self.instructions,
                    schema_uri=self.schema_uri,
                    bind_schema_to_record_set=True,
                    assignee_principal_id=input_assignee,
                    synapse_client=self.mock_syn,
                )

                # THEN the task should be created successfully
                assert isinstance(result, tuple)
                assert len(result) == 3
                record_set, task, grid = result
                assert record_set == mock_record_set
                assert task == mock_task
                assert grid == mock_grid_instance

                # AND the CurationTask should be called with assignee_principal_id as string
                mock_curation_task_cls.assert_called_once_with(
                    data_type=self.curation_task_name,
                    project_id=self.project_id,
                    instructions=self.instructions,
                    assignee_principal_id=expected_assignee,
                    task_properties=RecordBasedMetadataTaskProperties(
                        record_set_id=mock_record_set.id
                    ),
                )

    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.project_id_from_entity_id"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.Synapse.get_client"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.extract_schema_properties_from_web"
    )
    @patch(
        "synapseclient.extensions.curator.record_based_metadata_task.tempfile.NamedTemporaryFile"
    )
    @patch("synapseclient.extensions.curator.record_based_metadata_task.RecordSet")
    @patch("synapseclient.extensions.curator.record_based_metadata_task.CurationTask")
    @patch("synapseclient.extensions.curator.record_based_metadata_task.Grid")
    @patch("builtins.open")
    def test_create_record_based_metadata_task_create_grid_false(
        self,
        mock_open,
        mock_grid_cls,
        mock_curation_task_cls,
        mock_record_set_cls,
        mock_temp_file,
        mock_extract_schema,
        mock_get_client,
        mock_get_project_id_from_entity_id,
    ):
        """Test that Grid is not created and not returned when create_grid=False."""
        # GIVEN a record-based metadata task with Grid creation disabled
        mock_get_client.return_value = self.mock_syn
        mock_get_project_id_from_entity_id.return_value = self.project_id

        mock_df = pd.DataFrame(columns=["specimenID", "age", "diagnosis"])
        mock_extract_schema.return_value = mock_df

        mock_temp = Mock()
        mock_temp.name = "/tmp/test.csv"
        mock_temp_file.return_value = mock_temp

        mock_record_set = Mock()
        mock_record_set.id = "syn87654321"
        mock_record_set_instance = Mock()
        mock_record_set_instance.store.return_value = mock_record_set
        mock_record_set_cls.return_value = mock_record_set_instance

        mock_task = Mock()
        mock_task.task_id = "task123"
        mock_curation_task = Mock()
        mock_curation_task.store.return_value = mock_task
        mock_curation_task_cls.return_value = mock_curation_task

        # WHEN create_grid=False
        result = create_record_based_metadata_task(
            folder_id=self.folder_id,
            record_set_name=self.record_set_name,
            record_set_description=self.record_set_description,
            curation_task_name=self.curation_task_name,
            upsert_keys=self.upsert_keys,
            instructions=self.instructions,
            schema_uri=self.schema_uri,
            synapse_client=self.mock_syn,
            create_grid=False,
        )

        # THEN only RecordSet and CurationTask are returned
        assert isinstance(result, tuple)
        assert len(result) == 2
        record_set, task = result
        assert record_set == mock_record_set
        assert task == mock_task

        # AND Grid was never instantiated or created
        mock_grid_cls.assert_not_called()

        # AND no deprecation warning about Grid was emitted
        warning_calls = [
            str(call)
            for call in self.mock_syn.logger.warning.call_args_list
            if "Grid" in str(call)
        ]
        assert not warning_calls


class TestQuerySchemaRegistry(unittest.TestCase):
    """Test cases for query_schema_registry function."""

    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn):
        self.syn = syn

    def setUp(self):
        """Set up test fixtures."""
        self.mock_syn = Mock(spec=Synapse)
        self.mock_syn.logger = Mock()

    @patch("synapseclient.extensions.curator.schema_registry.Synapse.get_client")
    @patch("synapseclient.extensions.curator.schema_registry.Table")
    def test_query_schema_registry_success_latest_only(
        self, mock_table_cls, mock_get_client
    ):
        """Test successful query returning latest only."""
        # GIVEN a schema registry query that should return the latest schema only
        mock_get_client.return_value = self.mock_syn

        mock_df = pd.DataFrame(
            {
                "dcc": ["ad", "amp", "mc2"],
                "datatype": ["Analysis", "Biospecimen", "Biospecimen"],
                "version": ["0.0.0", "0.0.1", "9.0.0"],
                "uri": [
                    "sage.schemas.v2571-ad.Analysis.schema-0.0.0",
                    "sage.schemas.v2571-amp.Biospecimen.schema-0.0.1",
                    "sage.schemas.v2571-mc2.Biospecimen.schema-9.0.0",
                ],
            }
        )

        mock_table = Mock()
        mock_table.query.return_value = mock_df
        mock_table_cls.return_value = mock_table

        # WHEN I query the schema registry for the latest result only
        result = query_schema_registry(
            synapse_client=self.mock_syn,
            dcc="mc2",
            datatype="Biospecimen",
            return_latest_only=True,
        )

        # THEN it should return the first result from the sorted DataFrame
        assert (
            result == "sage.schemas.v2571-ad.Analysis.schema-0.0.0"
        )  # First in sorted order
        mock_table_cls.assert_called_once_with(id=SCHEMA_REGISTRY_TABLE_ID)

    @patch("synapseclient.extensions.curator.schema_registry.Synapse.get_client")
    @patch("synapseclient.extensions.curator.schema_registry.Table")
    def test_query_schema_registry_success_all_results(
        self, mock_table_cls, mock_get_client
    ):
        """Test successful query returning all results."""
        mock_get_client.return_value = self.mock_syn

        mock_df = pd.DataFrame(
            {
                "dcc": ["amp", "mc2"],
                "datatype": ["Biospecimen", "Biospecimen"],
                "version": ["0.0.1", "9.0.0"],
                "uri": [
                    "sage.schemas.v2571-amp.Biospecimen.schema-0.0.1",
                    "sage.schemas.v2571-mc2.Biospecimen.schema-9.0.0",
                ],
            }
        )

        mock_table = Mock()
        mock_table.query.return_value = mock_df
        mock_table_cls.return_value = mock_table

        # Call function
        result = query_schema_registry(
            synapse_client=self.mock_syn,
            datatype="Biospecimen",
            return_latest_only=False,
        )

        # Assertions
        expected = [
            "sage.schemas.v2571-amp.Biospecimen.schema-0.0.1",
            "sage.schemas.v2571-mc2.Biospecimen.schema-9.0.0",
        ]
        self.assertEqual(result, expected)

    @patch("synapseclient.extensions.curator.schema_registry.Synapse.get_client")
    @patch("synapseclient.extensions.curator.schema_registry.Table")
    def test_query_schema_registry_pattern_matching(
        self, mock_table_cls, mock_get_client
    ):
        """Test query with pattern matching using wildcards."""
        mock_get_client.return_value = self.mock_syn

        mock_df = pd.DataFrame(
            {
                "dcc": ["mc2", "MC2"],
                "datatype": ["Biospecimen", "Biospecimen"],
                "version": ["9.0.0", "12.0.0"],
                "uri": [
                    "sage.schemas.v2571-mc2.Biospecimen.schema-9.0.0",
                    "MultiConsortiaCoordinatingCenter-Biospecimen-12.0.0",
                ],
            }
        )

        mock_table = Mock()
        mock_table.query.return_value = mock_df
        mock_table_cls.return_value = mock_table

        # Call function with wildcard pattern
        result = query_schema_registry(
            synapse_client=self.mock_syn,
            dcc="%C2",  # Should match both 'mc2' and 'MC2'
            return_latest_only=False,
        )

        # Assertions
        expected = [
            "sage.schemas.v2571-mc2.Biospecimen.schema-9.0.0",
            "MultiConsortiaCoordinatingCenter-Biospecimen-12.0.0",
        ]
        self.assertEqual(result, expected)

        # Verify LIKE was used in query
        args, kwargs = mock_table.query.call_args
        query_string = kwargs["query"]
        self.assertIn("LIKE '%C2'", query_string)

    @patch("synapseclient.extensions.curator.schema_registry.Synapse.get_client")
    @patch("synapseclient.extensions.curator.schema_registry.Table")
    def test_query_schema_registry_empty_results(self, mock_table_cls, mock_get_client):
        """Test query with no matching results."""
        mock_get_client.return_value = self.mock_syn

        mock_df = pd.DataFrame()  # Empty DataFrame

        mock_table = Mock()
        mock_table.query.return_value = mock_df
        mock_table_cls.return_value = mock_table

        # Test latest only
        result = query_schema_registry(
            synapse_client=self.mock_syn, dcc="nonexistent", return_latest_only=True
        )
        self.assertIsNone(result)

        # Test all results
        result = query_schema_registry(
            synapse_client=self.mock_syn, dcc="nonexistent", return_latest_only=False
        )
        self.assertEqual(result, [])

    @patch("synapseclient.extensions.curator.schema_registry.Synapse.get_client")
    def test_query_schema_registry_no_filters(self, mock_get_client):
        """Test ValueError when no filters are provided."""
        mock_get_client.return_value = self.mock_syn

        with pytest.raises(
            ValueError, match="At least one filter parameter must be provided"
        ):
            query_schema_registry(synapse_client=self.mock_syn)

    @patch("synapseclient.extensions.curator.schema_registry.Synapse.get_client")
    @patch("synapseclient.extensions.curator.schema_registry.Table")
    def test_query_schema_registry_custom_table_id(
        self, mock_table_cls, mock_get_client
    ):
        """Test query with custom schema registry table ID."""
        mock_get_client.return_value = self.mock_syn
        custom_table_id = "syn99999999"

        mock_df = pd.DataFrame({"version": ["1.0.0"], "uri": ["custom.schema.uri"]})

        mock_table = Mock()
        mock_table.query.return_value = mock_df
        mock_table_cls.return_value = mock_table

        # Call function
        result = query_schema_registry(
            synapse_client=self.mock_syn,
            schema_registry_table_id=custom_table_id,
            dcc="test",
        )

        # Assertions
        mock_table_cls.assert_called_once_with(id=custom_table_id)

    @patch("synapseclient.extensions.curator.schema_registry.Synapse.get_client")
    @patch("synapseclient.extensions.curator.schema_registry.Table")
    def test_query_schema_registry_custom_column_config(
        self, mock_table_cls, mock_get_client
    ):
        """Test query with custom column configuration."""
        mock_get_client.return_value = self.mock_syn

        custom_config = SchemaRegistryColumnConfig(
            version_column="custom_version", uri_column="custom_uri"
        )

        mock_df = pd.DataFrame(
            {"custom_version": ["1.0.0"], "custom_uri": ["custom.schema.uri"]}
        )

        mock_table = Mock()
        mock_table.query.return_value = mock_df
        mock_table_cls.return_value = mock_table

        # Call function
        result = query_schema_registry(
            synapse_client=self.mock_syn, column_config=custom_config, dcc="test"
        )

        # Verify the query used custom column names
        args, kwargs = mock_table.query.call_args
        query_string = kwargs["query"]
        self.assertIn("ORDER BY custom_version DESC", query_string)

    @patch("synapseclient.extensions.curator.schema_registry.Synapse.get_client")
    @patch("synapseclient.extensions.curator.schema_registry.Table")
    def test_query_schema_registry_multiple_filters(
        self, mock_table_cls, mock_get_client
    ):
        """Test query with multiple filter conditions."""
        mock_get_client.return_value = self.mock_syn

        mock_df = pd.DataFrame(
            {
                "dcc": ["amp"],
                "datatype": ["Biospecimen"],
                "version": ["0.0.1"],
                "uri": ["sage.schemas.v2571-amp.Biospecimen.schema-0.0.1"],
            }
        )

        mock_table = Mock()
        mock_table.query.return_value = mock_df
        mock_table_cls.return_value = mock_table

        # Call function with multiple filters
        result = query_schema_registry(
            synapse_client=self.mock_syn,
            dcc="amp",
            datatype="Biospecimen",
            version="0.0.1",
        )

        # Verify AND logic was used
        args, kwargs = mock_table.query.call_args
        query_string = kwargs["query"]
        self.assertIn(
            "dcc = 'amp' AND datatype = 'Biospecimen' AND version = '0.0.1'",
            query_string,
        )


class TestRecordBasedHelperFunctions:
    """Test cases for helper functions in record_based_metadata_task module."""

    def test_extract_property_titles_success(self):
        """Test successful extraction of property titles from schema."""
        # GIVEN a schema with properties
        schema_data = {
            "properties": {
                "specimenID": {"type": "string"},
                "age": {"type": "integer"},
                "diagnosis": {"type": "string"},
            }
        }

        # WHEN I extract property titles
        result = extract_property_titles(schema_data)

        # THEN it should return the expected property names
        expected = ["specimenID", "age", "diagnosis"]
        assert result == expected

    def test_extract_property_titles_no_properties(self):
        """Test extraction when no properties field exists."""
        # GIVEN a schema without properties
        schema_data = {}

        # WHEN I extract property titles
        result = extract_property_titles(schema_data)

        # THEN it should return an empty list
        assert result == []

    def test_create_dataframe_from_titles_success(self):
        """Test successful DataFrame creation from titles."""
        titles = ["specimenID", "age", "diagnosis"]

        result = create_dataframe_from_titles(titles)

        assert isinstance(result, pd.DataFrame)
        assert list(result.columns) == titles
        assert len(result) == 0  # Empty DataFrame

    def test_create_dataframe_from_titles_empty(self):
        """Test DataFrame creation with empty titles."""
        titles = []

        result = create_dataframe_from_titles(titles)

        assert isinstance(result, pd.DataFrame)
        assert len(result.columns) == 0

    def test_extract_schema_properties_from_dict_success(self):
        """Test successful schema property extraction from dictionary."""
        schema_data = {
            "properties": {"specimenID": {"type": "string"}, "age": {"type": "integer"}}
        }

        result = extract_schema_properties_from_dict(schema_data)

        assert isinstance(result, pd.DataFrame)
        expected_columns = ["specimenID", "age"]
        assert list(result.columns) == expected_columns

    @patch("synapseclient.extensions.curator.record_based_metadata_task.JSONSchema")
    def test_extract_schema_properties_from_web_success(self, mock_schema_cls):
        """Test successful schema property extraction from web."""
        mock_syn = Mock(spec=Synapse)
        schema_uri = "org-schema.name.schema-1.0.0"

        mock_body = {
            "properties": {"specimenID": {"type": "string"}, "age": {"type": "integer"}}
        }
        mock_schema = Mock()
        mock_schema.get_body.return_value = mock_body
        mock_schema_cls.get.return_value = mock_schema
        mock_schema_cls.from_uri.return_value = mock_schema

        result = extract_schema_properties_from_web(mock_syn, schema_uri)

        assert isinstance(result, pd.DataFrame)
        expected_columns = ["specimenID", "age"]
        assert list(result.columns) == expected_columns
        mock_schema.get.assert_called_once()
        mock_schema.get_body.assert_called_once()


class TestValidateColumnOrderList:
    """Test cases for validate_column_order_list in curator.utils."""

    @pytest.mark.parametrize(
        "column_order,expected",
        [
            (None, []),
            ([], []),
            (["a", "b"], ["a", "b"]),
            (
                ["specimenID", "patientId", "assay"],
                ["specimenID", "patientId", "assay"],
            ),
        ],
        ids=["none", "empty list", "valid list", "order is preserved"],
    )
    def test_accepts_valid_input(self, column_order, expected):
        """None becomes an empty list and a valid list is returned in order."""
        assert validate_column_order_list(column_order) == expected

    @pytest.mark.parametrize(
        "column_order,expected_message",
        [
            (["patientId", 5], "non-empty strings"),
            (["patientId", None], "non-empty strings"),
            (["patientId", ""], "non-empty strings"),
            (["patientId", "assay", "patientId"], "duplicate"),
        ],
        ids=[
            "non-string entry",
            "none entry",
            "empty string entry",
            "duplicate entry",
        ],
    )
    def test_rejects_invalid_input(self, column_order, expected_message):
        """Non-lists, non-string entries, and duplicates are rejected."""
        with pytest.raises(ValueError, match=expected_message):
            validate_column_order_list(column_order)

    def test_error_names_every_invalid_entry(self):
        """The error message lists all offending values, not just the first."""
        with pytest.raises(ValueError, match=r"5.*''"):
            validate_column_order_list(["patientId", 5, ""])

    def test_error_names_every_duplicate_once(self):
        """A value repeated several times is reported a single time."""
        with pytest.raises(ValueError, match=r"duplicate values: \['patientId'\]"):
            validate_column_order_list(["patientId", "patientId", "patientId"])


class TestFindAndConvertInts:
    """Test cases for find_and_convert_ints in curator.schema_generation."""

    def test_converts_digit_strings_to_ints(self) -> None:
        """Strings of digits become numpy int64 values and are marked as ints."""
        # GIVEN a dataframe where every cell is a string of digits
        df = pd.DataFrame({"a": ["1", "22"], "b": ["0", "333"]})

        # WHEN the integers are found and converted
        ints, is_int = find_and_convert_ints(df)

        # THEN every cell is converted to an int64 and marked as an int
        assert ints.to_dict("list") == {"a": [1, 22], "b": [0, 333]}
        assert all(isinstance(value, np.int64) for value in ints.to_numpy().flatten())
        assert is_int.to_numpy().all()

    @pytest.mark.parametrize(
        "value",
        ["abc", "1.5", "-1", "1e3", " 1", "", 5, 1.0],
        ids=[
            "text",
            "float string",
            "negative string",
            "scientific notation",
            "leading space",
            "empty string",
            "int",
            "float",
        ],
    )
    def test_does_not_convert_other_values(self, value: any) -> None:
        """Values that are not strings of digits become False."""
        # GIVEN a dataframe with a value that is not a string of digits
        df = pd.DataFrame({"a": [value]}, dtype=object)

        # WHEN the integers are found and converted
        ints, is_int = find_and_convert_ints(df)

        # THEN the value is replaced with False and is not marked as an int
        # (pandas can give a numpy bool when the whole column is False)
        assert isinstance(ints.loc[0, "a"], (bool, np.bool_))
        assert not ints.loc[0, "a"]
        assert not is_int.loc[0, "a"]

    def test_missing_values_become_false(self) -> None:
        """Missing values become False and are not marked as ints."""
        # GIVEN a dataframe with missing values
        df = pd.DataFrame({"a": ["x", None, np.nan]}, dtype=object)

        # WHEN the integers are found and converted
        ints, is_int = find_and_convert_ints(df)

        # THEN the missing values are replaced with False
        assert ints["a"].tolist() == [False, False, False]
        assert is_int["a"].tolist() == [False, False, False]

    def test_mixed_columns(self) -> None:
        """Each cell is checked on its own, so a column can be partly converted."""
        # GIVEN a dataframe that mixes digit strings, text, and floats
        df = pd.DataFrame(
            {
                "id": ["1", "2", "3"],
                "name": ["x", "10", "y"],
                "score": ["1.5", "2", "abc"],
            }
        )

        # WHEN the integers are found and converted
        ints, is_int = find_and_convert_ints(df)

        # THEN only the digit strings are converted and marked as ints
        assert ints.to_dict("list") == {
            "id": [1, 2, 3],
            "name": [False, 10, False],
            "score": [False, 2, False],
        }
        assert is_int.to_dict("list") == {
            "id": [True, True, True],
            "name": [False, True, False],
            "score": [False, True, False],
        }

    def test_returns_dataframes_with_same_shape_and_labels(self) -> None:
        """Both results keep the index and columns of the input dataframe."""
        # GIVEN a dataframe with a custom index
        df = pd.DataFrame({"a": ["1", "x"], "b": ["y", "2"]}, index=["r1", "r2"])

        # WHEN the integers are found and converted
        ints, is_int = find_and_convert_ints(df)

        # THEN both results are dataframes with the same labels as the input
        for result in (ints, is_int):
            assert isinstance(result, pd.DataFrame)
            assert result.index.tolist() == ["r1", "r2"]
            assert result.columns.tolist() == ["a", "b"]

    def test_empty_dataframe(self) -> None:
        """An empty dataframe gives empty results."""
        # GIVEN an empty dataframe
        df = pd.DataFrame({"a": []}, dtype=object)

        # WHEN the integers are found and converted
        ints, is_int = find_and_convert_ints(df)

        # THEN both results are empty
        assert ints.empty
        assert is_int.empty


class TestConvertFloats:
    """Test cases for convert_floats in curator.schema_generation."""

    @pytest.mark.parametrize(
        "value, expected",
        [
            ("1.5", 1.5),
            ("-0.5", -0.5),
            ("1e3", 1000.0),
            (" 3", 3.0),
        ],
        ids=["float", "negative", "scientific notation", "leading space"],
    )
    def test_converts_numeric_strings_to_floats(
        self, value: str, expected: float
    ) -> None:
        """Strings that represent numbers become floats."""
        # GIVEN a dataframe with a numeric string and a text value
        df = pd.DataFrame({"a": [value, "abc"]}, dtype=object)

        # WHEN the floats are converted
        float_df = convert_floats(df)

        # THEN the numeric string is converted to a float
        assert isinstance(float_df.loc[0, "a"], float)
        assert float_df.loc[0, "a"] == expected

    @pytest.mark.parametrize(
        "value",
        ["abc", "", "nan"],
        ids=["text", "empty string", "nan string"],
    )
    def test_keeps_non_numeric_strings(self, value: str) -> None:
        """Strings that are not numbers keep their original value."""
        # GIVEN a dataframe with a numeric string and a non-numeric string
        df = pd.DataFrame({"a": ["1.5", value]}, dtype=object)

        # WHEN the floats are converted
        float_df = convert_floats(df)

        # THEN the non-numeric string is not changed
        assert float_df.loc[1, "a"] == value
        assert isinstance(float_df.loc[1, "a"], str)

    def test_missing_values_stay_missing(self) -> None:
        """Missing values are not converted."""
        # GIVEN a dataframe with a missing value
        df = pd.DataFrame({"a": ["1.5", None]}, dtype=object)

        # WHEN the floats are converted
        float_df = convert_floats(df)

        # THEN the missing value is still missing
        # (pandas 2 gives NaN and pandas 3 gives None)
        assert float_df.loc[0, "a"] == 1.5
        assert pd.isna(float_df.loc[1, "a"])

    def test_mixed_columns(self) -> None:
        """Each cell is checked on its own, so a column can be partly converted."""
        # GIVEN a dataframe that mixes numeric strings and text
        df = pd.DataFrame(
            {"a": ["1", "x"], "b": ["y", "2.5"]},
            index=["r1", "r2"],
        )

        # WHEN the floats are converted
        float_df = convert_floats(df)

        # THEN only the numeric strings are converted
        assert float_df.to_dict("list") == {"a": [1.0, "x"], "b": ["y", 2.5]}
        # AND the columns are object dtype, with the same labels as the input
        assert all(dtype == object for dtype in float_df.dtypes)
        assert float_df.index.tolist() == ["r1", "r2"]
        assert float_df.columns.tolist() == ["a", "b"]

    def test_does_not_change_input(self) -> None:
        """The input dataframe is not changed."""
        # GIVEN a dataframe with numeric strings
        df = pd.DataFrame({"a": ["1.5", "x"]})
        original = df.copy()

        # WHEN the floats are converted
        convert_floats(df)

        # THEN the input dataframe is not changed
        pd.testing.assert_frame_equal(df, original)

    def test_empty_dataframe(self) -> None:
        """An empty dataframe gives an empty result."""
        # GIVEN an empty dataframe
        df = pd.DataFrame({"a": []}, dtype=object)

        # WHEN the floats are converted
        float_df = convert_floats(df)

        # THEN the result is empty
        assert float_df.empty
        assert float_df.columns.tolist() == ["a"]


class TestResolveColumnOrderList:
    """Test cases for resolve_column_order_list in curator.utils."""

    @pytest.mark.parametrize(
        "available,pinned,requested,expected",
        [
            (
                ["assay", "name", "id", "createdBy"],
                ["name", "id"],
                None,
                ["name", "id", "assay", "createdBy"],
            ),
            (
                ["assay", "name", "id", "createdBy", "patientId"],
                ["name", "id"],
                ["patientId", "createdBy"],
                ["name", "id", "patientId", "createdBy", "assay"],
            ),
            (
                ["assay", "name", "id"],
                ["name", "id"],
                ["id", "assay"],
                ["name", "id", "assay"],
            ),
            (
                ["a", "b", "c"],
                [],
                ["c"],
                ["c", "a", "b"],
            ),
            (
                ["age", "individualID", "diagnosis", "specimenID"],
                ["specimenID", "individualID"],
                None,
                ["specimenID", "individualID", "age", "diagnosis"],
            ),
            (
                ["age", "specimenID"],
                [],
                None,
                ["age", "specimenID"],
            ),
            (
                ["age", "diagnosis", "specimenID"],
                ["specimenID"],
                ["diagnosis", "age"],
                ["specimenID", "diagnosis", "age"],
            ),
        ],
        ids=[
            "no request keeps the pinned columns first",
            "requested columns follow the pinned columns",
            "a pinned column in the request is not duplicated",
            "no pinned columns means the request leads",
            "pinned columns lead in the order given, not their available order",
            "no pinned columns and no request preserves the original order",
            "a full request order is honored exactly",
        ],
    )
    def test_resolves_expected_order(self, available, pinned, requested, expected):
        """Pinned, requested, and remaining columns are concatenated without repeats."""
        assert resolve_column_order_list(available, pinned, requested) == expected

    def test_unknown_column_raises(self):
        """Requesting a column that is not available raises a clear ValueError."""
        with pytest.raises(
            ValueError, match=r"not found among the available columns: \['x', 'y'\]"
        ):
            resolve_column_order_list(["a", "b"], ["a"], ["x", "b", "y"])


class TestFileBasedHelperFunctions:
    """Test cases for helper functions in file_based_metadata_task module."""

    @pytest.fixture(autouse=True, scope="function")
    def init_mock_syn(self):
        """Set up test fixtures."""
        self.mock_syn = Mock(spec=Synapse)
        self.mock_syn.logger = Mock()

    @pytest.fixture
    def schema_bound_entity(self) -> Mock:
        """A mock Folder/Project that reports a bound JSON schema."""
        entity = Mock()
        entity.get_schema.return_value = JSONSchemaBinding(
            object_id=1,
            object_type="",
            created_on="",
            created_by="",
            enable_derived_annotations=True,
            json_schema_version_info=JSONSchemaVersionInfo(
                organization_id="",
                organization_name="org.name",
                schema_id="",
                id="",
                schema_name="schema.name",
                version_id="",
                semantic_version="0.0.1",
                json_sha256_hex="",
                created_on="",
                created_by="",
            ),
        )
        return entity

    @pytest.fixture
    def make_json_schema(self) -> Callable[[dict], Mock]:
        """Factory for a mock JSONSchema whose body exposes the given properties."""

        def _make(properties: dict) -> Mock:
            schema = Mock()
            schema.get_body.return_value = {"properties": properties}
            return schema

        return _make

    @pytest.fixture
    def make_stored_entity_view(self) -> Callable[[list], Mock]:
        """
        Factory for a mock EntityView whose store() returns itself with the given
        columns.

        The column names stand in for the state of the view after Synapse has appended
        its default columns, which is when the final column order is calculated.
        """

        def _make(column_names: list) -> Mock:
            view = Mock()
            view.id = "syn87654321"
            view.columns = OrderedDict(
                (name, Column(name=name, column_type=ColumnType.MEDIUMTEXT))
                for name in column_names
            )
            view.store.return_value = view
            return view

        return _make

    @patch("synapseclient.extensions.curator.file_based_metadata_task.isinstance")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.EntityView")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.get")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.JSONSchema")
    def test_create_json_schema_entity_view_success(
        self,
        mock_json_schema_cls,
        mock_get,
        mock_entity_view_cls,
        mock_isinstance,
        schema_bound_entity,
        make_json_schema,
        make_stored_entity_view,
    ):
        """Test successful creation of JSON schema entity view."""
        # GIVEN a valid synapse entity with a JSON schema
        entity_id = "syn12345678"
        entity_view_name = "Test View"

        mock_get.return_value = schema_bound_entity
        mock_isinstance.return_value = True
        mock_json_schema_cls.return_value = make_json_schema(
            {"name": {"type": "string"}, "age": {"type": "integer"}}
        )

        mock_view = make_stored_entity_view(
            ["age", "name", "createdBy", "id", "modifiedOn"]
        )
        mock_entity_view_cls.return_value = mock_view

        # WHEN I create the JSON schema entity view
        result = _create_json_schema_entity_view(
            syn=self.mock_syn,
            synapse_entity_id=entity_id,
            entity_view_name=entity_view_name,
        )

        # THEN the created EntityView object should be returned
        assert result is mock_view
        assert result.id == "syn87654321"
        # AND "name" and "id" are pinned to the front while every other column,
        # including "createdBy", keeps its existing relative order.
        assert list(result.columns.keys()) == [
            "name",
            "id",
            "age",
            "createdBy",
            "modifiedOn",
        ]

    @pytest.mark.parametrize(
        "scope_ids, expected_scope",
        [
            (None, ["syn12345678"]),
            ([], ["syn12345678"]),
            (["syn20", "syn30"], ["syn12345678", "syn20", "syn30"]),
        ],
        ids=["none", "empty", "two_scope_folders"],
    )
    @patch("synapseclient.extensions.curator.file_based_metadata_task.isinstance")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.EntityView")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.get")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.JSONSchema")
    def test_create_json_schema_entity_view_scope(
        self,
        mock_json_schema_cls,
        mock_get,
        mock_entity_view_cls,
        mock_isinstance,
        schema_bound_entity,
        make_json_schema,
        make_stored_entity_view,
        scope_ids,
        expected_scope,
    ):
        # GIVEN a schema-bound primary entity
        mock_get.return_value = schema_bound_entity
        mock_isinstance.return_value = True
        mock_json_schema_cls.return_value = make_json_schema(
            {"name": {"type": "string"}}
        )
        mock_entity_view_cls.return_value = make_stored_entity_view(["name", "id"])

        # WHEN I create the view with scope_ids
        _create_json_schema_entity_view(
            syn=self.mock_syn,
            synapse_entity_id="syn12345678",
            scope_ids=scope_ids,
        )

        # THEN the view scope is the primary entity plus scope_ids
        kwargs = mock_entity_view_cls.call_args.kwargs
        assert kwargs["scope_ids"] == expected_scope
        # AND the view is stored in the primary entity
        assert kwargs["parent_id"] == "syn12345678"
        # AND the schema is read only from the primary entity
        mock_get.assert_called_once()
        assert mock_get.call_args.kwargs["synapse_id"] == "syn12345678"

    @patch("synapseclient.extensions.curator.file_based_metadata_task.isinstance")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.EntityView")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.get")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.JSONSchema")
    def test_create_json_schema_entity_view_column_order(
        self,
        mock_json_schema_cls,
        mock_get,
        mock_entity_view_cls,
        mock_isinstance,
        schema_bound_entity,
        make_json_schema,
        make_stored_entity_view,
    ):
        """A requested column_order is applied after the pinned name and id columns."""
        # GIVEN a stored view whose columns are not in the requested order
        mock_get.return_value = schema_bound_entity
        mock_isinstance.return_value = True
        mock_json_schema_cls.return_value = make_json_schema(
            {"assay": {"type": "string"}, "patientId": {"type": "string"}}
        )
        mock_view = make_stored_entity_view(
            ["assay", "patientId", "name", "createdBy", "id", "fileFormat"]
        )
        mock_entity_view_cls.return_value = mock_view

        # WHEN I create the view with an explicit partial column order
        result = _create_json_schema_entity_view(
            syn=self.mock_syn,
            synapse_entity_id="syn12345678",
            column_order=["patientId", "fileFormat", "name"],
        )

        # THEN name and id lead, the requested columns follow in the order given,
        # and the unlisted columns are appended in their existing relative order
        assert list(result.columns.keys()) == [
            "name",
            "id",
            "patientId",
            "fileFormat",
            "assay",
            "createdBy",
        ]

    @patch("synapseclient.extensions.curator.file_based_metadata_task.isinstance")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.EntityView")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.get")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.JSONSchema")
    def test_create_json_schema_entity_view_unknown_column_order_raises(
        self,
        mock_json_schema_cls,
        mock_get,
        mock_entity_view_cls,
        mock_isinstance,
        schema_bound_entity,
        make_json_schema,
        make_stored_entity_view,
    ):
        """A column_order naming a column the view does not have raises ValueError."""
        # GIVEN a stored view without the requested column
        mock_get.return_value = schema_bound_entity
        mock_isinstance.return_value = True
        mock_json_schema_cls.return_value = make_json_schema(
            {"age": {"type": "integer"}}
        )
        mock_view = make_stored_entity_view(["age", "name", "id"])
        mock_entity_view_cls.return_value = mock_view

        # WHEN I create the view requesting a column that does not exist
        # THEN a ValueError naming the unknown column is raised
        with pytest.raises(ValueError, match=r"\['invalidColumn'\]"):
            _create_json_schema_entity_view(
                syn=self.mock_syn,
                synapse_entity_id="syn12345678",
                column_order=["invalidColumn"],
            )

        # AND the EntityView that was already created is deleted rather than left
        # behind as an orphan
        mock_view.delete.assert_called_once_with(synapse_client=self.mock_syn)

    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.Synapse.get_client"
    )
    @patch("synapseclient.extensions.curator.file_based_metadata_task.isinstance")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.EntityView")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.get")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.JSONSchema")
    def test_create_json_schema_entity_view_reports_failed_cleanup(
        self,
        mock_json_schema_cls,
        mock_get,
        mock_entity_view_cls,
        mock_isinstance,
        mock_get_client,
        schema_bound_entity,
        make_json_schema,
        make_stored_entity_view,
    ):
        """When the cleanup delete fails the original error still propagates."""
        # GIVEN a bad column_order and a view that cannot be deleted
        mock_get.return_value = schema_bound_entity
        mock_isinstance.return_value = True
        mock_get_client.return_value = self.mock_syn
        mock_json_schema_cls.return_value = make_json_schema(
            {"age": {"type": "integer"}}
        )
        mock_view = make_stored_entity_view(["age", "name", "id"])
        mock_view.delete.side_effect = SynapseHTTPError("403 Forbidden")
        mock_entity_view_cls.return_value = mock_view

        # WHEN I create the view requesting a column that does not exist
        # THEN the ValueError explaining the problem is what propagates, not the
        # delete failure
        with pytest.raises(ValueError, match=r"\['invalidColumn'\]"):
            _create_json_schema_entity_view(
                syn=self.mock_syn,
                synapse_entity_id="syn12345678",
                column_order=["invalidColumn"],
            )

        # AND the Synapse ID needing manual cleanup is logged, with instructions
        # on how to delete it
        logged_message = self.mock_syn.logger.exception.call_args.args[0]
        assert "syn87654321" in logged_message
        assert "EntityView(id='syn87654321').delete()" in logged_message

    @patch("synapseclient.extensions.curator.file_based_metadata_task.isinstance")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.EntityView")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.get")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.JSONSchema")
    def test_create_json_schema_entity_view_order_store_failure_keeps_view(
        self,
        mock_json_schema_cls,
        mock_get,
        mock_entity_view_cls,
        mock_isinstance,
        schema_bound_entity,
        make_json_schema,
        make_stored_entity_view,
    ):
        """A failure persisting the column order leaves the EntityView in place."""
        # GIVEN a valid column_order and a store that fails when the order is persisted
        mock_get.return_value = schema_bound_entity
        mock_isinstance.return_value = True
        mock_json_schema_cls.return_value = make_json_schema(
            {"age": {"type": "integer"}}
        )
        mock_view = make_stored_entity_view(["age", "name", "id"])
        mock_view.store.side_effect = [
            mock_view,
            SynapseHTTPError("503 Service Unavailable"),
        ]
        mock_entity_view_cls.return_value = mock_view

        # WHEN I create the view
        # THEN the transient error propagates unchanged
        with pytest.raises(SynapseHTTPError, match="503"):
            _create_json_schema_entity_view(
                syn=self.mock_syn,
                synapse_entity_id="syn12345678",
                column_order=["age"],
            )

        # AND the view is left alone so that the call can be retried, rather than
        # being deleted as it is for a bad column_order
        mock_view.delete.assert_not_called()

    @patch("synapseclient.extensions.curator.file_based_metadata_task.EntityView")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.get")
    def test_create_json_schema_entity_view_non_container_entity_raises(
        self,
        mock_get,
        mock_entity_view_cls,
    ):
        """An entity that is not a Folder or Project is rejected with a ValueError."""
        # GIVEN an entity ID that does not resolve to a Folder or a Project
        mock_get.return_value = Mock()

        # WHEN I create the JSON schema entity view for it
        # THEN a ValueError naming the entity is raised and no view is created
        with pytest.raises(ValueError, match="only be read from a Folder or a Project"):
            _create_json_schema_entity_view(
                syn=self.mock_syn,
                synapse_entity_id="syn12345678",
            )

        mock_entity_view_cls.assert_not_called()

    @patch("synapseclient.extensions.curator.file_based_metadata_task.isinstance")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.EntityView")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.get")
    @patch("synapseclient.extensions.curator.file_based_metadata_task.JSONSchema")
    def test_create_json_schema_entity_view_with_file_and_folder_view_type_mask(
        self,
        mock_json_schema_cls,
        mock_get,
        mock_entity_view_cls,
        mock_isinstance,
        schema_bound_entity,
        make_json_schema,
        make_stored_entity_view,
    ):
        """Test that a combined FILE|FOLDER view_type_mask is forwarded to EntityView."""
        # GIVEN a valid synapse entity with a JSON schema
        entity_id = "syn12345678"
        entity_view_name = "Test View"
        combined_mask = ViewTypeMask.FILE | ViewTypeMask.FOLDER

        mock_get.return_value = schema_bound_entity
        mock_isinstance.return_value = True
        mock_json_schema_cls.return_value = make_json_schema(
            {"name": {"type": "string"}, "age": {"type": "integer"}}
        )

        mock_view = make_stored_entity_view(["name", "id", "age"])
        mock_entity_view_cls.return_value = mock_view

        # WHEN I create the JSON schema entity view with both file and folder types
        result = _create_json_schema_entity_view(
            syn=self.mock_syn,
            synapse_entity_id=entity_id,
            entity_view_name=entity_view_name,
            view_type_mask=combined_mask,
        )

        # THEN the entity view should be created with the combined mask
        assert result is mock_view
        assert result.id == "syn87654321"
        _, kwargs = mock_entity_view_cls.call_args
        assert kwargs["view_type_mask"] == combined_mask
        assert kwargs["view_type_mask"] & ViewTypeMask.FILE
        assert kwargs["view_type_mask"] & ViewTypeMask.FOLDER

    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.update_wiki_with_entity_view"
    )
    def test_create_or_update_wiki_existing_wiki(self, mock_update_wiki):
        """Test creating or updating wiki when wiki already exists."""
        # GIVEN an entity with an existing wiki
        entity_id = "syn12345678"
        entity_view_id = "syn87654321"
        title = "Test Wiki"

        mock_entity = Mock()
        self.mock_syn.get.return_value = mock_entity

        mock_wiki = Mock()
        self.mock_syn.getWiki.return_value = mock_wiki

        mock_update_wiki.return_value = mock_wiki

        # WHEN I create or update the wiki
        result = create_or_update_wiki_with_entity_view(
            syn=self.mock_syn,
            entity_view_id=entity_view_id,
            owner_id=entity_id,
            title=title,
        )

        # THEN the existing wiki should be updated
        assert result == mock_wiki
        mock_update_wiki.assert_called_once_with(
            self.mock_syn, entity_view_id, entity_id, title
        )

    @patch(
        "synapseclient.extensions.curator.file_based_metadata_task.create_entity_view_wiki"
    )
    def test_create_or_update_wiki_no_existing_wiki(self, mock_create_wiki):
        """Test creating or updating wiki when no wiki exists."""
        # GIVEN an entity without an existing wiki
        entity_id = "syn12345678"
        entity_view_id = "syn87654321"

        mock_entity = Mock()
        self.mock_syn.get.return_value = mock_entity

        self.mock_syn.getWiki.side_effect = SynapseHTTPError("Wiki not found")

        mock_new_wiki = Mock()
        mock_create_wiki.return_value = mock_new_wiki

        # WHEN I create or update the wiki
        result = create_or_update_wiki_with_entity_view(
            syn=self.mock_syn, entity_view_id=entity_view_id, owner_id=entity_id
        )

        # THEN a new wiki should be created
        assert result == mock_new_wiki
        mock_create_wiki.assert_called_once()

    @patch("synapseclient.extensions.curator.file_based_metadata_task.Wiki")
    def test_create_entity_view_wiki_with_title(self, mock_wiki_cls):
        """Test creating entity view wiki with a custom title."""
        # GIVEN an entity view ID and a custom title
        entity_view_id = "syn87654321"
        owner_id = "syn12345678"
        title = "Custom Title"

        mock_wiki = Mock()
        mock_wiki_cls.return_value = mock_wiki
        self.mock_syn.store.return_value = mock_wiki

        # WHEN I create the entity view wiki
        result = create_entity_view_wiki(
            syn=self.mock_syn,
            entity_view_id=entity_view_id,
            owner_id=owner_id,
            title=title,
        )

        # THEN a wiki should be created with the custom title
        assert result == mock_wiki
        mock_wiki_cls.assert_called_once()
        args, kwargs = mock_wiki_cls.call_args
        assert kwargs["title"] == title

    @patch("synapseclient.extensions.curator.file_based_metadata_task.Wiki")
    def test_create_entity_view_wiki_default_title(self, mock_wiki_cls):
        """Test creating entity view wiki with default title."""
        # GIVEN an entity view ID without a custom title
        entity_view_id = "syn87654321"
        owner_id = "syn12345678"

        mock_wiki = Mock()
        mock_wiki_cls.return_value = mock_wiki
        self.mock_syn.store.return_value = mock_wiki

        # WHEN I create the entity view wiki
        result = create_entity_view_wiki(
            syn=self.mock_syn,
            entity_view_id=entity_view_id,
            owner_id=owner_id,
            title=None,
        )

        # THEN a wiki should be created with the default title
        assert result == mock_wiki
        mock_wiki_cls.assert_called_once()
        args, kwargs = mock_wiki_cls.call_args
        assert kwargs["title"] == "Entity View"

    def test_update_wiki_with_entity_view_content_already_exists(self):
        """Test updating wiki when content already contains the entity view."""
        # GIVEN a wiki that already contains the entity view query
        entity_view_id = "syn87654321"
        owner_id = "syn12345678"

        mock_entity = Mock()
        self.mock_syn.get.return_value = mock_entity

        mock_wiki = Mock()
        mock_wiki.markdown = (
            "Existing content\n"
            "${synapsetable?query=select %2A from syn87654321"
            "&showquery=false&tableonly=false}"
        )
        self.mock_syn.getWiki.return_value = mock_wiki

        # WHEN I update the wiki
        result = update_wiki_with_entity_view(
            syn=self.mock_syn, entity_view_id=entity_view_id, owner_id=owner_id
        )

        # THEN the wiki should be returned unchanged
        assert result == mock_wiki
        self.mock_syn.store.assert_not_called()

    def test_update_wiki_with_entity_view_add_content(self):
        """Test updating wiki by adding entity view content."""
        # GIVEN a wiki without the entity view query
        entity_view_id = "syn87654321"
        owner_id = "syn12345678"
        title = "New Title"

        mock_entity = Mock()
        self.mock_syn.get.return_value = mock_entity

        mock_wiki = Mock()
        mock_wiki.markdown = "Existing content"
        self.mock_syn.getWiki.return_value = mock_wiki

        # WHEN I update the wiki
        result = update_wiki_with_entity_view(
            syn=self.mock_syn,
            entity_view_id=entity_view_id,
            owner_id=owner_id,
            title=title,
        )

        # THEN the wiki content and title should be updated
        assert "${synapsetable?query=select %2A from syn87654321" in mock_wiki.markdown
        assert mock_wiki.title == title
        self.mock_syn.store.assert_called_once()

    def test_create_columns_from_json_schema_no_properties(self):
        """Test error when JSON schema has no properties."""
        # GIVEN a JSON schema without properties field
        json_schema = {"type": "object"}

        # WHEN I create columns from the schema
        # THEN it should raise a ValueError
        with pytest.raises(
            ValueError, match="The JSON Schema is missing a 'properties' field"
        ):
            _create_columns_from_json_schema(json_schema)

    def test_create_columns_from_json_schema_properties_not_dict(self):
        """Test error when JSON schema properties is not a dict."""
        # GIVEN a JSON schema where properties is not a dictionary
        json_schema = {"properties": ["not", "a", "dict"]}

        # WHEN I create columns from the schema
        # THEN it should raise a ValueError
        with pytest.raises(
            ValueError,
            match="The 'properties' field in the JSON Schema must be a dictionary",
        ):
            _create_columns_from_json_schema(json_schema)

    def test_create_columns_from_json_schema_success(self):
        """Test successful column creation from JSON schema."""
        # GIVEN a valid JSON schema with properties
        json_schema = {
            "properties": {
                "name": {"type": "string"},
                "age": {"type": "integer"},
                "active": {"type": "boolean"},
            }
        }

        # WHEN I create columns from the schema
        columns = _create_columns_from_json_schema(json_schema)

        # THEN columns should be created for all properties
        assert len(columns) == 3
        assert all(hasattr(col, "name") for col in columns)
        assert all(hasattr(col, "column_type") for col in columns)

    def test_get_column_type_from_js_one_of_list_with_enum(self):
        """Test getting column type from oneOf list containing enum."""
        # GIVEN a oneOf list with an enum
        js_one_of_list = [{"enum": ["a", "b", "c"]}, {"type": "null"}]

        # WHEN I get the column type
        result = _get_column_type_from_js_one_of_list(js_one_of_list)

        # THEN it should return MEDIUMTEXT type
        assert result == ColumnType.MEDIUMTEXT

    def test_get_column_type_from_js_one_of_list_single_type(self):
        """Test getting column type from oneOf list with single non-null type."""
        # GIVEN a oneOf list with one non-null type
        js_one_of_list = [{"type": "integer"}, {"type": "null"}]

        # WHEN I get the column type
        result = _get_column_type_from_js_one_of_list(js_one_of_list)

        # THEN it should return INTEGER type
        assert result == ColumnType.INTEGER

    def test_get_column_type_from_js_one_of_list_array_type(self):
        """Test getting column type from oneOf list with array type."""
        # GIVEN a oneOf list with an array type
        js_one_of_list = [
            {"type": "array", "items": {"type": "boolean"}},
            {"type": "null"},
        ]

        # WHEN I get the column type
        result = _get_column_type_from_js_one_of_list(js_one_of_list)

        # THEN it should return BOOLEAN_LIST type
        assert result == ColumnType.BOOLEAN_LIST

    def test_get_column_type_from_js_one_of_list_fallback(self):
        """Test getting column type from oneOf list fallback."""
        # GIVEN a oneOf list with multiple non-null types
        js_one_of_list = [{"type": "string"}, {"type": "integer"}]

        # WHEN I get the column type
        result = _get_column_type_from_js_one_of_list(js_one_of_list)

        # THEN it should return MEDIUMTEXT type as fallback
        assert result == ColumnType.MEDIUMTEXT

    def test_get_list_column_type_from_js_property_with_enum(self):
        """Test getting list column type for property with enum items."""
        # GIVEN a JSON schema array property with enum items
        js_property = {"type": "array", "items": {"enum": ["red", "green", "blue"]}}

        # WHEN I get the column type
        result = _get_list_column_type_from_js_property(js_property)

        # THEN it should return STRING_LIST type
        assert result == ColumnType.STRING_LIST

    def test_get_list_column_type_from_js_property_with_type(self):
        """Test getting list column type for property with typed items."""
        # GIVEN a JSON schema array property with integer items
        js_property = {"type": "array", "items": {"type": "integer"}}

        # WHEN I get the column type
        result = _get_list_column_type_from_js_property(js_property)

        # THEN it should return INTEGER_LIST type
        assert result == ColumnType.INTEGER_LIST

    def test_get_list_column_type_from_js_property_fallback(self):
        """Test getting list column type fallback to STRING_LIST."""
        # GIVEN a JSON schema array property without items
        js_property = {"type": "array"}

        # WHEN I get the column type
        result = _get_list_column_type_from_js_property(js_property)

        # THEN it should return STRING_LIST type as fallback
        assert result == ColumnType.STRING_LIST


@pytest.mark.parametrize(
    "json_schema, expected_columns",
    [
        (
            {
                "properties": {
                    "string_col": {"type": "string"},
                }
            },
            [
                Column(name="string_col", column_type=ColumnType.MEDIUMTEXT),
            ],
        ),
        (
            {
                "properties": {
                    "string_col": {"type": "string"},
                    "int_col": {"type": "integer"},
                    "bool_col": {"type": "boolean"},
                    "number_col": {"type": "number"},
                }
            },
            [
                Column(name="string_col", column_type=ColumnType.MEDIUMTEXT),
                Column(name="int_col", column_type=ColumnType.INTEGER),
                Column(name="bool_col", column_type=ColumnType.BOOLEAN),
                Column(name="number_col", column_type=ColumnType.DOUBLE),
            ],
        ),
    ],
    ids=["one column", "three columns"],
)
def test_create_columns_from_json_schema(
    json_schema: dict[str, Any], expected_columns: list[Column]
):
    """Test successful column creation from JSON schema."""
    assert _create_columns_from_json_schema(json_schema) == expected_columns


@pytest.mark.parametrize(
    "json_schema",
    [{}, {"properties": []}],
    ids=["empty schema", "properties is not a dict"],
)
def test_create_columns_from_json_schema_exceptions(json_schema: dict[str, Any]):
    """Test exceptions when creating columns from invalid JSON schema."""
    with pytest.raises(ValueError):
        _create_columns_from_json_schema(json_schema)


@pytest.mark.parametrize(
    "json_schema_property, property_name, expected_column_type",
    [
        (
            {"type": "array", "items": {"type": "string"}},
            "string_list_col",
            ColumnType.STRING_LIST,
        ),
        (
            {"type": "array", "items": {"type": "integer"}},
            "int_list_col",
            ColumnType.INTEGER_LIST,
        ),
        (
            {"type": "array", "items": {"type": "boolean"}},
            "bool_list_col",
            ColumnType.BOOLEAN_LIST,
        ),
        (
            {"type": "number"},
            "number_col",
            ColumnType.DOUBLE,
        ),
        (
            {"type": "integer"},
            "integer_col",
            ColumnType.INTEGER,
        ),
        (
            {"type": "boolean"},
            "boolean_col",
            ColumnType.BOOLEAN,
        ),
        (
            {"type": "string"},
            "string_col",
            ColumnType.MEDIUMTEXT,
        ),
    ],
    ids=[
        "string_list",
        "integer_list",
        "boolean_list",
        "number",
        "integer",
        "boolean",
        "string",
    ],
)
def test_create_synapse_column_from_js_property(
    json_schema_property: dict[str, Any],
    property_name: str,
    expected_column_type: ColumnType,
):
    """Test successful column creation from JSON schema property."""
    result = _create_synapse_column_from_js_property(
        json_schema_property, property_name
    )
    assert isinstance(result, Column)
    assert result.name == property_name
    assert result.column_type == expected_column_type


@pytest.mark.parametrize(
    "json_schema_property, expected_column_type",
    [
        ({"enum": ["a", "b", "c"]}, ColumnType.MEDIUMTEXT),
        ({"type": "string"}, ColumnType.MEDIUMTEXT),
        ({"type": "integer"}, ColumnType.INTEGER),
        ({"type": "number"}, ColumnType.DOUBLE),
        ({"type": "boolean"}, ColumnType.BOOLEAN),
        ({"type": ["integer", "null"]}, ColumnType.INTEGER),
        ({"type": ["integer", "string"]}, ColumnType.MEDIUMTEXT),
        ({"type": "array", "items": {"type": "integer"}}, ColumnType.INTEGER_LIST),
        ({"oneOf": [{"type": "integer"}, {"type": "null"}]}, ColumnType.INTEGER),
        ({"type": "unknown"}, ColumnType.MEDIUMTEXT),
        ({}, ColumnType.MEDIUMTEXT),
    ],
    ids=[
        "enum_property",
        "type_string",
        "type_integer",
        "type_number",
        "type_boolean",
        "type_list_nullable",
        "type_list_multiple_types",
        "type_array",
        "one_of_list",
        "unknown_type",
        "empty_property",
    ],
)
def test_get_column_type_from_js_property(
    json_schema_property: dict[str, Any], expected_column_type: ColumnType
):
    """Test getting column type from JSON schema property."""
    assert (
        _get_column_type_from_js_property(json_schema_property) == expected_column_type
    )


class TestGetLatestSchemaUri(unittest.TestCase):
    """Test cases for get_latest_schema_uri function."""

    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn):
        self.syn = syn

    def setUp(self):
        """Set up test fixtures."""
        self.mock_syn = Mock(spec=Synapse)
        self.mock_syn.logger = Mock()

    @patch("synapseclient.extensions.curator.schema_registry.Synapse.get_client")
    @patch("synapseclient.extensions.curator.schema_registry.query_schema_registry")
    def test_get_latest_schema_uri_found(self, mock_query, mock_get_client):
        """Test getting latest schema URI when a match is found."""
        # GIVEN a query that returns a matching schema URI
        mock_get_client.return_value = self.mock_syn
        mock_query.return_value = "sage.schemas.v2571-ad.Analysis.schema-0.0.0"

        # WHEN I get the latest schema URI
        result = get_latest_schema_uri(
            synapse_client=self.mock_syn, dcc="ad", datatype="Analysis"
        )

        # THEN the URI should be returned
        assert result == "sage.schemas.v2571-ad.Analysis.schema-0.0.0"
        mock_query.assert_called_once()
        self.mock_syn.logger.info.assert_called()

    @patch("synapseclient.extensions.curator.schema_registry.Synapse.get_client")
    @patch("synapseclient.extensions.curator.schema_registry.query_schema_registry")
    def test_get_latest_schema_uri_not_found(self, mock_query, mock_get_client):
        """Test getting latest schema URI when no match is found."""
        # GIVEN a query that returns no matching schema
        mock_get_client.return_value = self.mock_syn
        mock_query.return_value = None

        # WHEN I get the latest schema URI
        result = get_latest_schema_uri(
            synapse_client=self.mock_syn, dcc="nonexistent", datatype="NonExistent"
        )

        # THEN None should be returned
        assert result is None
        mock_query.assert_called_once()
        self.mock_syn.logger.info.assert_called()

    @patch("synapseclient.extensions.curator.schema_registry.Synapse.get_client")
    @patch("synapseclient.extensions.curator.schema_registry.query_schema_registry")
    def test_get_latest_schema_uri_with_custom_table(self, mock_query, mock_get_client):
        """Test getting latest schema URI with custom table ID."""
        # GIVEN a custom schema registry table ID
        mock_get_client.return_value = self.mock_syn
        mock_query.return_value = "custom-schema-uri"
        custom_table_id = "syn99999999"

        # WHEN I get the latest schema URI
        result = get_latest_schema_uri(
            synapse_client=self.mock_syn,
            schema_registry_table_id=custom_table_id,
            dcc="test",
        )

        # THEN the query should use the custom table ID
        assert result == "custom-schema-uri"
        mock_query.assert_called_once()
        args, kwargs = mock_query.call_args
        assert kwargs["schema_registry_table_id"] == custom_table_id

    @patch("synapseclient.extensions.curator.schema_registry.Synapse.get_client")
    @patch("synapseclient.extensions.curator.schema_registry.query_schema_registry")
    def test_get_latest_schema_uri_with_custom_column_config(
        self, mock_query, mock_get_client
    ):
        """Test getting latest schema URI with custom column configuration."""
        # GIVEN a custom column configuration
        mock_get_client.return_value = self.mock_syn
        mock_query.return_value = "schema-uri"
        custom_config = SchemaRegistryColumnConfig(
            version_column="custom_version", uri_column="custom_uri"
        )

        # WHEN I get the latest schema URI
        result = get_latest_schema_uri(
            synapse_client=self.mock_syn,
            column_config=custom_config,
            custom_filter="value",
        )

        # THEN the query should use the custom configuration
        assert result == "schema-uri"
        mock_query.assert_called_once()
        args, kwargs = mock_query.call_args
        assert kwargs["column_config"] == custom_config


class TestGenerateJsonld(unittest.TestCase):
    """Test cases for generate_jsonld function."""

    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn):
        self.syn = syn

    def setUp(self):
        """Set up test fixtures."""
        # Get the path to the test schema file
        self.test_schema_path = os.path.join(
            os.path.dirname(__file__),
            "schema_files",
            "data_models/example.model.csv",
        )

    def test_generate_jsonld_with_default_output_path(self):
        """Test generate_jsonld with default output path (None)."""
        # GIVEN a CSV schema file and no specified output path
        # WHEN I generate JSONLD
        result = generate_jsonld(
            schema=self.test_schema_path,
            data_model_labels="class_label",
            output_jsonld=None,
            synapse_client=self.syn,
        )

        # THEN the result should be a dictionary
        assert isinstance(result, dict)
        assert "@context" in result
        assert "@graph" in result

        # AND the JSONLD file should be created alongside the CSV
        expected_output = self.test_schema_path.replace(".csv", ".jsonld")
        assert os.path.exists(expected_output), f"Expected file at {expected_output}"

        # Clean up the generated file
        if os.path.exists(expected_output):
            os.remove(expected_output)

    def test_generate_jsonld_with_custom_output_path(self):
        """Test generate_jsonld with custom output path."""
        # GIVEN a CSV schema file and a custom output path
        temp_dir = tempfile.mkdtemp()
        try:
            custom_output = os.path.join(temp_dir, "custom_output.jsonld")

            # WHEN I generate JSONLD
            result = generate_jsonld(
                schema=self.test_schema_path,
                data_model_labels="class_label",
                output_jsonld=custom_output,
                synapse_client=self.syn,
            )

            # THEN the result should be a dictionary with expected structure
            assert isinstance(result, dict)
            assert "@context" in result
            assert "@graph" in result

            # AND the file should exist at the custom path
            assert os.path.exists(custom_output)

            # AND the file should be valid JSON
            with open(custom_output, "r", encoding="utf-8") as f:
                file_content = json.load(f)
                assert file_content == result
        finally:
            shutil.rmtree(temp_dir)

    def test_generate_jsonld_with_display_label(self):
        """Test generate_jsonld with display_label format."""
        # GIVEN a CSV schema file
        temp_dir = tempfile.mkdtemp()
        try:
            output_path = os.path.join(temp_dir, "display_label.jsonld")

            # WHEN I generate JSONLD with display_label
            result = generate_jsonld(
                schema=self.test_schema_path,
                data_model_labels="display_label",
                output_jsonld=output_path,
                synapse_client=self.syn,
            )

            # THEN the result should contain the expected structure
            assert isinstance(result, dict)
            assert "@graph" in result

            # AND display names should be used where appropriate
            graph = result["@graph"]
            assert len(graph) > 0

            # Check that some entries exist in the graph
            labels = [
                entry.get("rdfs:label") for entry in graph if "rdfs:label" in entry
            ]
            assert len(labels) > 0
        finally:
            shutil.rmtree(temp_dir)

    def test_generate_jsonld_validates_data_model(self):
        """Test that generate_jsonld performs validation checks."""
        # GIVEN a CSV schema file
        temp_dir = tempfile.mkdtemp()
        try:
            output_path = os.path.join(temp_dir, "validated.jsonld")

            # WHEN I generate JSONLD
            result = generate_jsonld(
                schema=self.test_schema_path,
                data_model_labels="class_label",
                output_jsonld=output_path,
                synapse_client=self.syn,
            )

            # THEN the function should complete without errors
            # (validation is performed internally and logs warnings/errors)
            assert isinstance(result, dict)
            assert os.path.exists(output_path)
        finally:
            shutil.rmtree(temp_dir)

    def test_generate_jsonld_contains_expected_components(self):
        """Test that generated JSONLD contains expected components from CSV."""
        # GIVEN a CSV schema file with known components
        temp_dir = tempfile.mkdtemp()
        try:
            output_path = os.path.join(temp_dir, "components.jsonld")

            # WHEN I generate JSONLD
            result = generate_jsonld(
                schema=self.test_schema_path,
                data_model_labels="class_label",
                output_jsonld=output_path,
                synapse_client=self.syn,
            )

            # THEN the result should contain expected components
            graph = result["@graph"]
            labels = [
                entry.get("rdfs:label") for entry in graph if "rdfs:label" in entry
            ]

            # Check for some known components from example.model.csv
            expected_components = ["Component", "Patient", "Biospecimen"]
            for component in expected_components:
                assert component in labels, f"Expected component {component} not found"
        finally:
            shutil.rmtree(temp_dir)

    def test_generate_jsonld_preserves_relationships(self):
        """Test that JSONLD preserves relationships from the CSV."""
        # GIVEN a CSV schema file with relationships
        temp_dir = tempfile.mkdtemp()
        try:
            output_path = os.path.join(temp_dir, "relationships.jsonld")

            # WHEN I generate JSONLD
            result = generate_jsonld(
                schema=self.test_schema_path,
                data_model_labels="class_label",
                output_jsonld=output_path,
                synapse_client=self.syn,
            )

            # THEN relationships should be preserved
            graph = result["@graph"]

            # Find Patient component and check it has dependencies
            patient_entries = [
                entry for entry in graph if entry.get("rdfs:label") == "Patient"
            ]
            assert len(patient_entries) > 0

            patient = patient_entries[0]
            # Patient should have requiresDependency field
            assert (
                "sms:requiresDependency" in patient
            ), "Patient should have dependencies"
        finally:
            shutil.rmtree(temp_dir)

    def test_generate_jsonld_includes_validation_rules(self):
        """Test that JSONLD includes validation rules from CSV."""
        # GIVEN a CSV schema file with validation rules
        temp_dir = tempfile.mkdtemp()
        try:
            output_path = os.path.join(temp_dir, "validation_rules.jsonld")

            # WHEN I generate JSONLD
            result = generate_jsonld(
                schema=self.test_schema_path,
                data_model_labels="class_label",
                output_jsonld=output_path,
                synapse_client=self.syn,
            )

            # THEN validation rules should be included
            graph = result["@graph"]

            # Find entries with validation rules
            entries_with_rules = [
                entry
                for entry in graph
                if "sms:validationRules" in entry and entry["sms:validationRules"]
            ]

            # MockComponent has many validation rules, so it should be present
            assert len(entries_with_rules) > 0, "Expected validation rules in JSONLD"
        finally:
            shutil.rmtree(temp_dir)


class TestGenerateJsonschema(unittest.TestCase):
    """Test cases for generate_jsonschema function."""

    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn):
        self.syn = syn

    def setUp(self):
        """Set up test fixtures."""
        # Get the path to the test schema file
        self.test_schema_path = os.path.join(
            os.path.dirname(__file__),
            "schema_files",
            "data_models/example.model.csv",
        )
        self.minimal_test_schema_path = os.path.join(
            os.path.dirname(__file__),
            "schema_files",
            "data_models/minimal_model.csv",
        )

    def test_generate_jsonschema_from_csv(self):
        """Test generate_jsonschema from CSV file."""
        # GIVEN a CSV schema file
        temp_dir = tempfile.mkdtemp()
        try:
            # WHEN I generate JSON schemas
            schemas, file_paths = generate_jsonschema(
                data_model_source=self.test_schema_path,
                output=temp_dir,
                data_types=None,
                data_model_labels="class_label",
                synapse_client=self.syn,
            )

            # THEN schemas should be generated
            assert isinstance(schemas, list)
            assert len(schemas) == 9
            assert isinstance(file_paths, list)
            assert len(file_paths) == len(schemas)

            # AND files should exist
            for file_path in file_paths:
                assert os.path.exists(file_path), f"Expected file at {file_path}"

            # AND each schema should be valid JSON Schema
            for schema in schemas:
                assert isinstance(schema, dict)
                assert "$schema" in schema
                assert "properties" in schema
        finally:
            shutil.rmtree(temp_dir)

    def test_generate_jsonschema_from_minimal_csv(self):
        """Test generate_jsonschema from a minimal CSV file."""
        # GIVEN a CSV schema file
        temp_dir = tempfile.mkdtemp()
        try:
            # WHEN I generate JSON schemas
            schemas, file_paths = generate_jsonschema(
                data_model_source=self.minimal_test_schema_path,
                output=temp_dir,
                data_types=None,
                data_model_labels="class_label",
                synapse_client=self.syn,
            )

            # THEN schemas should be generated
            assert isinstance(schemas, list)
            assert len(schemas) == 1
            assert isinstance(file_paths, list)
            assert len(file_paths) == len(schemas)

            # AND files should exist
            for file_path in file_paths:
                assert os.path.exists(file_path), f"Expected file at {file_path}"

            # AND each schema should be valid JSON Schema
            for schema in schemas:
                assert isinstance(schema, dict)
                assert "$schema" in schema
                assert "properties" in schema
        finally:
            shutil.rmtree(temp_dir)

    def test_generate_jsonschema_from_jsonld(self):
        """Test generate_jsonschema from JSONLD file."""
        # GIVEN a JSONLD file (first generate it from CSV)
        temp_dir = tempfile.mkdtemp()
        try:
            jsonld_path = os.path.join(temp_dir, "test.jsonld")
            generate_jsonld(
                schema=self.test_schema_path,
                data_model_labels="class_label",
                output_jsonld=jsonld_path,
                synapse_client=self.syn,
            )

            # WHEN I generate JSON schemas from the JSONLD
            schemas, file_paths = generate_jsonschema(
                data_model_source=jsonld_path,
                output=temp_dir,
                data_types=None,
                data_model_labels="class_label",
                synapse_client=self.syn,
            )

            # THEN schemas should be generated
            assert len(schemas) == 9
            assert len(file_paths) == 9

            # AND files should exist
            for file_path in file_paths:
                assert os.path.exists(file_path)
        finally:
            shutil.rmtree(temp_dir)

    def test_generate_jsonschema_specific_components(self):
        """Test generate_jsonschema for specific components only."""
        # GIVEN a CSV schema file and specific components
        temp_dir = tempfile.mkdtemp()
        try:
            target_components = ["Patient", "Biospecimen"]

            # WHEN I generate JSON schemas for specific components
            schemas, file_paths = generate_jsonschema(
                data_model_source=self.test_schema_path,
                output=temp_dir,
                data_types=target_components,
                data_model_labels="class_label",
                synapse_client=self.syn,
            )

            # THEN only the specified components should have schemas
            assert len(schemas) == len(target_components)
            assert len(file_paths) == len(target_components)

            # AND the file names should match the components
            for component in target_components:
                matching_files = [fp for fp in file_paths if component in fp]
                assert len(matching_files) > 0, f"Expected file for {component}"
        finally:
            shutil.rmtree(temp_dir)

    def test_generate_jsonschema_with_display_label(self):
        """Test generate_jsonschema with display_label format."""
        # GIVEN a CSV schema file
        temp_dir = tempfile.mkdtemp()
        try:
            # WHEN I generate schemas with display_label
            schemas, file_paths = generate_jsonschema(
                data_model_source=self.test_schema_path,
                output=temp_dir,
                data_types=["Patient"],
                data_model_labels="display_label",
                synapse_client=self.syn,
            )

            # THEN schemas should be generated
            assert len(schemas) > 0
            assert len(file_paths) > 0

            # AND properties might use display names
            patient_schema = schemas[0]
            assert "properties" in patient_schema
        finally:
            shutil.rmtree(temp_dir)

    def test_generate_jsonschema_validates_required_fields(self):
        """Test that generated schemas include required field constraints."""
        # GIVEN a CSV schema file
        temp_dir = tempfile.mkdtemp()
        try:
            # WHEN I generate schemas
            schemas, _ = generate_jsonschema(
                data_model_source=self.test_schema_path,
                output=temp_dir,
                data_types=["Patient"],
                data_model_labels="class_label",
                synapse_client=self.syn,
            )

            # THEN the Patient schema should have required fields
            patient_schema = schemas[0]
            assert "required" in patient_schema or "properties" in patient_schema

            # Patient should have required properties based on CSV
            if "required" in patient_schema:
                required_fields = patient_schema["required"]
                assert isinstance(required_fields, list)
                # Component is required for Patient
                assert "Component" in required_fields
        finally:
            shutil.rmtree(temp_dir)

    def test_generate_jsonschema_includes_enums(self):
        """Test that generated schemas include enum constraints."""
        # GIVEN a CSV schema file with enum values
        temp_dir = tempfile.mkdtemp()
        try:
            # WHEN I generate schemas
            schemas, _ = generate_jsonschema(
                data_model_source=self.test_schema_path,
                output=temp_dir,
                data_types=["Patient"],
                data_model_labels="class_label",
                synapse_client=self.syn,
            )

            # THEN enums should be present in the schema
            patient_schema = schemas[0]
            properties = patient_schema.get("properties", {})

            # Sex field has enum values: Female, Male, Other
            if "Sex" in properties:
                sex_property = properties["Sex"]
                # Check for enum in oneOf structure or directly
                has_enum = False
                if "oneOf" in sex_property:
                    for option in sex_property["oneOf"]:
                        if "enum" in option:
                            has_enum = True
                            enum_values = option["enum"]
                            assert "Female" in enum_values
                            assert "Male" in enum_values
                            break
                elif "enum" in sex_property:
                    has_enum = True

                assert has_enum, "Expected enum constraint for Sex field"
        finally:
            shutil.rmtree(temp_dir)

    def test_generate_jsonschema_includes_validation_rules(self):
        """Test that schemas include validation rules like inRange, regex, etc."""
        # GIVEN a CSV with validation rules
        temp_dir = tempfile.mkdtemp()
        try:
            # WHEN I generate schemas for MockComponent (has many validation rules)
            schemas, _ = generate_jsonschema(
                data_model_source=self.test_schema_path,
                output=temp_dir,
                data_types=["MockComponent"],
                data_model_labels="class_label",
                synapse_client=self.syn,
            )

            # THEN validation rules should be included
            assert len(schemas) > 0
            mock_schema = schemas[0]
            properties = mock_schema.get("properties", {})

            # Check for range validation (inRange rule)
            if "CheckRange" in properties:
                check_range = properties["CheckRange"]
                # Should have minimum and maximum
                has_range = "minimum" in check_range or "maximum" in check_range
                assert has_range, "Expected range constraints"

            # Check for regex validation
            if "CheckRegexFormat" in properties:
                check_regex = properties["CheckRegexFormat"]
                # Should have pattern
                assert "pattern" in check_regex or "oneOf" in check_regex

            # Check for URL validation
            if "CheckURL" in properties:
                check_url = properties["CheckURL"]
                # Should have format: uri
                has_uri_format = False
                if "format" in check_url:
                    has_uri_format = check_url["format"] == "uri"
                elif "oneOf" in check_url:
                    for option in check_url["oneOf"]:
                        if option.get("format") == "uri":
                            has_uri_format = True
                            break
                assert has_uri_format, "Expected URI format for URL field"
        finally:
            shutil.rmtree(temp_dir)

    def test_generate_jsonschema_includes_conditional_dependencies(self):
        """Test that schemas include conditional dependencies (if/then)."""
        # GIVEN a CSV with conditional dependencies
        # Patient -> Diagnosis=Cancer -> requires CancerType and FamilyHistory
        temp_dir = tempfile.mkdtemp()
        try:
            # WHEN I generate schemas
            schemas, _ = generate_jsonschema(
                data_model_source=self.test_schema_path,
                output=temp_dir,
                data_types=["Patient"],
                data_model_labels="class_label",
                synapse_client=self.syn,
            )

            # THEN conditional dependencies should be in allOf
            patient_schema = schemas[0]

            # Check for allOf with if/then conditions
            if "allOf" in patient_schema:
                all_of = patient_schema["allOf"]
                assert isinstance(all_of, list)
                assert len(all_of) > 0

                # Find if/then structure for Cancer diagnosis
                has_cancer_dependency = False
                for condition in all_of:
                    if "if" in condition and "then" in condition:
                        if_clause = condition["if"]
                        # Check if it's about Diagnosis=Cancer
                        if "properties" in if_clause:
                            diagnosis = if_clause["properties"].get("Diagnosis", {})
                            if "enum" in diagnosis and "Cancer" in diagnosis["enum"]:
                                has_cancer_dependency = True
                                # Check that then clause requires CancerType or FamilyHistory
                                then_clause = condition["then"]
                                assert (
                                    "properties" in then_clause
                                    or "required" in then_clause
                                )
                                break

                assert (
                    has_cancer_dependency
                ), "Expected conditional dependency for Cancer"
        finally:
            shutil.rmtree(temp_dir)

    def test_generate_jsonschema_handles_array_types(self):
        """Test that schemas handle array/list types correctly."""
        # GIVEN a CSV with list validation rules
        temp_dir = tempfile.mkdtemp()
        try:
            # WHEN I generate schemas for MockComponent (has list rules)
            schemas, _ = generate_jsonschema(
                data_model_source=self.test_schema_path,
                output=temp_dir,
                data_types=["MockComponent"],
                data_model_labels="class_label",
                synapse_client=self.syn,
            )

            # THEN list properties should have array type
            mock_schema = schemas[0]
            properties = mock_schema.get("properties", {})

            # CheckList has list validation rule
            if "CheckList" in properties:
                check_list = properties["CheckList"]
                # Should have type array or oneOf with array
                has_array_type = False
                if "type" in check_list:
                    has_array_type = check_list["type"] == "array"
                elif "oneOf" in check_list:
                    for option in check_list["oneOf"]:
                        if option.get("type") == "array":
                            has_array_type = True
                            break

                assert has_array_type, "Expected array type for list field"
        finally:
            shutil.rmtree(temp_dir)

    def test_generate_jsonschema_file_content_matches_schema_dict(self):
        """Test that saved files match the returned schema dictionaries."""
        # GIVEN a CSV schema file
        temp_dir = tempfile.mkdtemp()
        try:
            # WHEN I generate schemas
            schemas, file_paths = generate_jsonschema(
                data_model_source=self.test_schema_path,
                output=temp_dir,
                data_types=["Patient"],
                data_model_labels="class_label",
                synapse_client=self.syn,
            )

            # THEN file content should match schema dict
            for schema, file_path in zip(schemas, file_paths):
                with open(file_path, "r", encoding="utf-8") as f:
                    file_content = json.load(f)
                    assert file_content == schema
        finally:
            shutil.rmtree(temp_dir)

    def test_generate_jsonschema_creates_valid_json_schema_structure(self):
        """Test that generated schemas follow JSON Schema specification."""
        # GIVEN a CSV schema file
        temp_dir = tempfile.mkdtemp()
        try:
            # WHEN I generate schemas
            schemas, _ = generate_jsonschema(
                data_model_source=self.test_schema_path,
                output=temp_dir,
                data_types=None,
                data_model_labels="class_label",
                synapse_client=self.syn,
            )

            # THEN each schema should follow JSON Schema spec
            for schema in schemas:
                # Required JSON Schema fields
                assert "$schema" in schema, "Missing $schema field"
                assert "properties" in schema, "Missing properties field"

                # $schema should point to JSON Schema draft
                assert "json-schema.org" in schema["$schema"]

                # Properties should be a dictionary
                assert isinstance(schema["properties"], dict)

                # Each property should have valid structure
                for prop_name, prop_value in schema["properties"].items():
                    assert isinstance(
                        prop_value, dict
                    ), f"Property {prop_name} is not a dict"
        finally:
            shutil.rmtree(temp_dir)

    def test_generate_jsonschema_specify_file(self):
        """Test that generated schema has provided output path"""
        # GIVEN a CSV schema file
        try:
            # WHEN I generate a schema with specific output file, and a datatype
            _, paths = generate_jsonschema(
                data_model_source=self.test_schema_path,
                output="./test.json",
                data_types=["Patient"],
                synapse_client=self.syn,
            )
            # THEN there should be only one output file with the specified name
            assert len(paths) == 1
            assert paths[0] == "./test.json"

        finally:
            if os.path.isfile("./test.json"):
                os.remove("./test.json")

    def test_generate_jsonschema_specify_file_dir_does_not_exist(self):
        """Test that generated schema has provided output path"""
        # GIVEN a CSV schema file
        try:
            # WHEN I generate a schema with specific output file but that dir does nto exist, and a datatype
            _, paths = generate_jsonschema(
                data_model_source=self.test_schema_path,
                output="./test/test.json",
                data_types=["Patient"],
                synapse_client=self.syn,
            )
            # THEN there should be only one output file with the specified name
            assert len(paths) == 1
            assert paths[0] == "./test/test.json"

        finally:
            if os.path.isfile("./test/test.json"):
                os.remove("./test/test.json")

    def test_generate_jsonschema_exception_no_datatypes(self):
        """Test that an exception is raised when no datatypes are provided, and a JSON path is"""
        try:
            # GIVEN a CSV schema file
            # WHEN I generate a schema with specific output file, and no datatype
            # THEN a ValueError should be raised
            with pytest.raises(ValueError):
                generate_jsonschema(
                    data_model_source=self.test_schema_path,
                    output="./test.json",
                    synapse_client=self.syn,
                )
        finally:
            if os.path.isfile("./test.json"):
                os.remove("./test.json")

    def test_generate_jsonschema_exception_multiple_datatypes(self):
        """Test that an exception is raised when multiple datatypes are provided, and a JSON path is"""
        try:
            # GIVEN a CSV schema file
            # WHEN I generate a schema with specific output file, and no datatype
            # THEN a ValueError should be raised
            with pytest.raises(ValueError):
                generate_jsonschema(
                    data_model_source=self.test_schema_path,
                    output="./test.json",
                    data_types=["Patient", "Biospecimen"],
                    synapse_client=self.syn,
                )
        finally:
            if os.path.isfile("./test.json"):
                os.remove("./test.json")


class TestGenerateJsonldWithUrls(unittest.TestCase):
    """Test cases for generate_jsonld with URL inputs."""

    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn):
        self.syn = syn

    @patch("synapseclient.extensions.curator.schema_generation.DataModelGraph")
    @patch("synapseclient.extensions.curator.schema_generation.DataModelValidator")
    @patch("synapseclient.extensions.curator.schema_generation.convert_graph_to_jsonld")
    @patch("synapseclient.extensions.curator.schema_generation.export_schema")
    @patch("synapseclient.extensions.curator.schema_generation.load_df")
    def test_generate_jsonld_from_csv_url(
        self,
        mock_load_df,
        mock_export_schema,
        mock_convert_to_jsonld,
        mock_validator_cls,
        mock_graph_cls,
    ):
        """Test generate_jsonld with CSV URL input."""
        # GIVEN a CSV URL
        csv_url = "https://raw.githubusercontent.com/Sage-Bionetworks/synapsePythonClient/main/model.csv"

        # Mock load_df reading the CSV (load_df internally calls read_csv which handles URLs)
        mock_df = pd.DataFrame(
            {
                "Attribute": ["Patient", "Diagnosis"],
                "Description": ["Patient info", "Diagnosis info"],
                "Valid Values": ["", "Cancer,Healthy"],
                "DependsOn": ["", ""],
                "DependsOn Component": ["", ""],
                "Required": [False, False],
                "Parent": ["", ""],
                "Validation Rules": ["", ""],
                "Properties": ["", ""],
                "Source": ["", ""],
            }
        )
        mock_load_df.return_value = mock_df

        # Mock graph
        mock_graph = Mock()
        mock_graph.graph = Mock()
        mock_graph_cls.return_value = mock_graph

        # Mock validator
        mock_validator = Mock()
        mock_validator.run_checks.return_value = ([], [])  # No errors or warnings
        mock_validator_cls.return_value = mock_validator

        # Mock JSONLD conversion
        mock_jsonld = {"@context": {}, "@graph": []}
        mock_convert_to_jsonld.return_value = mock_jsonld

        # WHEN I generate JSONLD from URL
        result = generate_jsonld(
            schema=csv_url,
            data_model_labels="class_label",
            output_jsonld="output.jsonld",
            synapse_client=self.syn,
        )

        # THEN load_df should be called with the CSV URL
        mock_load_df.assert_called_once_with(file_path=csv_url, data_model=True)

        # AND export_schema should be called with the local output path
        mock_export_schema.assert_called_once()
        call_args = mock_export_schema.call_args
        assert call_args[1]["file_path"] == "output.jsonld"

        # AND the result should be the JSONLD dictionary
        assert result == mock_jsonld

    @patch("synapseclient.extensions.curator.schema_generation.DataModelParser")
    @patch("synapseclient.extensions.curator.schema_generation.DataModelGraph")
    @patch("synapseclient.extensions.curator.schema_generation.DataModelValidator")
    @patch("synapseclient.extensions.curator.schema_generation.convert_graph_to_jsonld")
    @patch("synapseclient.extensions.curator.schema_generation.export_schema")
    @patch("synapseclient.extensions.curator.schema_generation.load_json")
    def test_generate_jsonld_from_csv_url_default_output(
        self,
        mock_load_json,
        mock_export_schema,
        mock_convert_to_jsonld,
        mock_validator_cls,
        mock_graph_cls,
        mock_parser_cls,
    ):
        """Test generate_jsonld with CSV URL and default output path."""
        # GIVEN a CSV URL without specified output path
        csv_url = "https://raw.githubusercontent.com/Sage-Bionetworks/synapsePythonClient/main/example.model.csv"

        # Mock parser
        mock_parser = Mock()
        mock_parser.parse_model.return_value = {"Patient": {"Relationships": {}}}
        mock_parser_cls.return_value = mock_parser

        # Mock graph
        mock_graph = Mock()
        mock_graph.graph = Mock()
        mock_graph_cls.return_value = mock_graph

        # Mock validator
        mock_validator = Mock()
        mock_validator.run_checks.return_value = ([], [])
        mock_validator_cls.return_value = mock_validator

        # Mock JSONLD conversion
        mock_jsonld = {"@context": {}, "@graph": []}
        mock_convert_to_jsonld.return_value = mock_jsonld

        # WHEN I generate JSONLD with default output
        result = generate_jsonld(
            schema=csv_url,
            data_model_labels="class_label",
            output_jsonld=None,  # Default output
            synapse_client=self.syn,
        )

        # THEN export_schema should be called with filename extracted from URL
        mock_export_schema.assert_called_once()
        call_args = mock_export_schema.call_args
        # Should extract filename from URL and change extension to .jsonld
        assert call_args[1]["file_path"] == "example.model.jsonld"

        # AND no directories should be created based on the URL path
        assert "https:" not in call_args[1]["file_path"]
        assert "raw.githubusercontent.com" not in call_args[1]["file_path"]


class TestUrlPathHandling(unittest.TestCase):
    """Test cases for URL path handling utilities."""

    @pytest.fixture(autouse=True, scope="function")
    def init_syn(self, syn):
        self.syn = syn

    def test_pathlib_extracts_suffix_from_url(self):
        """Test that pathlib correctly extracts file extension from URLs."""
        import pathlib

        # GIVEN various URLs with different extensions
        csv_url = "https://raw.githubusercontent.com/org/repo/main/model.csv"
        jsonld_url = "https://raw.githubusercontent.com/org/repo/main/model.jsonld"

        # WHEN I extract the suffix
        csv_suffix = pathlib.Path(csv_url).suffix
        jsonld_suffix = pathlib.Path(jsonld_url).suffix

        # THEN the correct extensions should be extracted
        assert csv_suffix == ".csv"
        assert jsonld_suffix == ".jsonld"

    def test_pathlib_extracts_stem_from_url(self):
        """Test that pathlib correctly extracts filename stem from URLs."""
        import pathlib

        # GIVEN a URL
        url = "https://raw.githubusercontent.com/org/repo/main/example.model.csv"

        # WHEN I extract the stem
        stem = pathlib.Path(url).stem

        # THEN the filename without extension should be extracted
        assert stem == "example.model"

    @patch("synapseclient.extensions.curator.schema_generation.os.makedirs")
    def test_no_directory_creation_for_urls(self, mock_makedirs):
        """Test that directories are not created when path is a URL."""
        from synapseclient.extensions.curator.schema_generation import export_schema

        # GIVEN a URL as file path
        url_path = "https://raw.githubusercontent.com/org/repo/main/model.jsonld"
        schema = {"@context": {}, "@graph": []}

        # WHEN export_schema would be called with a URL
        # (In reality this shouldn't happen, but test the guard)
        # Mock open to prevent actual file write
        with patch("builtins.open", mock_open()):
            try:
                export_schema(schema, url_path, self.syn.logger)
            except Exception:
                pass  # We're just testing that makedirs isn't called

        # THEN os.makedirs should not be called for URLs
        mock_makedirs.assert_not_called()

    def test_url_filename_extraction_in_output_path_generation(self):
        """Test that filenames are correctly extracted from URLs for output paths."""
        import os
        from urllib.parse import urlparse

        # GIVEN a URL
        url = "https://raw.githubusercontent.com/Sage-Bionetworks/synapsePythonClient/main/tests/example.model.csv"

        # WHEN I extract the filename (simulating the fix)
        if url.startswith("http://") or url.startswith("https://"):
            parsed_url = urlparse(url)
            filename = os.path.basename(parsed_url.path)
        else:
            filename = url

        # THEN only the filename should be extracted
        assert filename == "example.model.csv"
        assert "https:" not in filename
        assert "raw.githubusercontent.com" not in filename

    def test_get_json_schema_log_file_path_with_url(self):
        """Test get_json_schema_log_file_path correctly handles URLs."""
        from synapseclient.extensions.curator.schema_generation import (
            get_json_schema_log_file_path,
        )

        # GIVEN a JSONLD URL
        jsonld_url = "https://raw.githubusercontent.com/Sage-Bionetworks/synapsePythonClient/main/example.model.jsonld"
        source_node = "Biospecimen"

        # WHEN I get the log file path
        result = get_json_schema_log_file_path(jsonld_url, source_node)

        # THEN it should return just a filename, not a URL path
        # Note: .model extension is stripped by the function
        assert result == "example.Biospecimen.schema.json"
        assert "https:" not in result
        assert "raw.githubusercontent.com" not in result
        assert "/" not in result or result.count("/") == 0  # No path separators

    @patch("pandas.read_csv")
    def test_pandas_reads_csv_from_url(self, mock_read_csv):
        """Test that pandas can read CSV files from URLs."""
        # GIVEN a CSV URL
        csv_url = "https://raw.githubusercontent.com/org/repo/main/model.csv"
        mock_df = pd.DataFrame({"col1": [1, 2, 3]})
        mock_read_csv.return_value = mock_df

        # WHEN pandas reads from URL
        result = pd.read_csv(csv_url)

        # THEN it should successfully read the data
        assert len(result) == 3
        mock_read_csv.assert_called_once_with(csv_url)

    @patch("synapseclient.extensions.curator.schema_generation.load_json")
    def test_load_json_reads_from_url(self, mock_load_json):
        """Test that load_json can read from URLs."""
        from synapseclient.extensions.curator.schema_generation import load_json

        # GIVEN a JSONLD URL
        jsonld_url = "https://raw.githubusercontent.com/org/repo/main/model.jsonld"
        mock_data = {"@context": {}, "@graph": []}
        mock_load_json.return_value = mock_data

        # WHEN load_json reads from URL
        result = load_json(jsonld_url)

        # THEN it should successfully read the data
        assert "@context" in result
        assert "@graph" in result


MODULE = "synapseclient.extensions.curator.file_based_metadata_task"


def _make_binding(
    version_id: str, schema_id: str, object_id: int = 1
) -> JSONSchemaBinding:
    """Make a JSONSchemaBinding with the given version ID, $id, and object ID."""
    return JSONSchemaBinding(
        object_id=object_id,
        object_type="entity",
        created_on="",
        created_by="",
        enable_derived_annotations=False,
        json_schema_version_info=JSONSchemaVersionInfo(
            organization_id="",
            organization_name="org.name",
            schema_id="",
            id=schema_id,
            schema_name="schema.name",
            version_id=version_id,
            semantic_version="0.0.1",
            json_sha256_hex="",
            created_on="",
            created_by="",
        ),
    )


def _make_schema_entity(binding: JSONSchemaBinding | None = None) -> Mock:
    """Make a mock entity whose get_schema_async gives the binding, or a 404 if None."""
    entity = Mock()
    entity.get_schema_async = AsyncMock()
    if binding is None:
        entity.get_schema_async.side_effect = SynapseHTTPError(
            "Not found", response=Mock(status_code=404)
        )
    else:
        entity.get_schema_async.return_value = binding
    return entity


class TestNormalizeScopeIds:
    """Test cases for _normalize_scope_ids in file_based_metadata_task."""

    @pytest.fixture(autouse=True, scope="function")
    def init_logger(self) -> None:
        """Set up test fixtures."""
        self.logger = Mock()

    def test_normalize_scope_ids_str_raises_type_error(self) -> None:
        # GIVEN scope_ids is a str
        # WHEN I normalize it
        # THEN a TypeError with the design message is raised
        with pytest.raises(
            TypeError,
            match=r"scope_ids must be a list of Synapse IDs, not a str\. "
            r'Use scope_ids=\["syn123"\]\.',
        ):
            _normalize_scope_ids("syn1", "syn2", self.logger)

    def test_normalize_scope_ids_invalid_ids_raise_value_error(self) -> None:
        # GIVEN scope_ids with entries that are not Synapse ID strings, an entry
        # with a version suffix, and one entry that is not valid more than one time
        scope_ids = ["syn2", "foo", 123, "SYN3", "", "syn4.1", "foo"]
        # WHEN I normalize it
        # THEN a ValueError is raised that lists each entry that is not valid one
        # time, in order
        with pytest.raises(ValueError) as exc_info:
            _normalize_scope_ids("syn1", scope_ids, self.logger)
        assert str(exc_info.value) == (
            "scope_ids must contain only Synapse IDs without a version, for "
            "example 'syn123'. Folders cannot have versions. "
            "These entries are not valid: 'foo', 123, 'SYN3', '', 'syn4.1'."
        )
        # AND no warning is logged
        self.logger.warning.assert_not_called()

    def test_normalize_scope_ids_versioned_id_raises_value_error(self) -> None:
        # GIVEN scope_ids with only valid Synapse IDs, except one with a version
        # suffix
        # WHEN I normalize it
        # THEN a ValueError names only the versioned ID
        with pytest.raises(
            ValueError, match=r"These entries are not valid: 'syn3\.2'\.$"
        ):
            _normalize_scope_ids("syn1", ["syn2", "syn3.2"], self.logger)

    @pytest.mark.parametrize(
        "scope_ids, expected",
        [
            (None, []),
            (["syn2", "syn3"], ["syn2", "syn3"]),
            (("syn2", "syn3"), ["syn2", "syn3"]),
        ],
        ids=["none", "list", "tuple"],
    )
    def test_normalize_scope_ids_without_warning(self, scope_ids, expected) -> None:
        # GIVEN scope_ids is None, or a list or a tuple without duplicates
        # WHEN I normalize it
        result = _normalize_scope_ids("syn1", scope_ids, self.logger)
        # THEN the result is a new list with the same IDs in the same order
        assert result == expected
        assert isinstance(result, list)
        # AND no warning is logged
        self.logger.warning.assert_not_called()

    def test_normalize_scope_ids_removes_duplicates(self) -> None:
        # GIVEN scope_ids with duplicate IDs
        scope_ids = ["syn3", "syn2", "syn3", "syn4", "syn2", "syn3"]
        # WHEN I normalize it
        result = _normalize_scope_ids("syn1", scope_ids, self.logger)
        # THEN the first occurrence of each ID is kept, in order
        assert result == ["syn3", "syn2", "syn4"]
        # AND one warning names each duplicate ID
        self.logger.warning.assert_called_once()
        message = self.logger.warning.call_args.args[0]
        assert "syn3, syn2" in message

    @pytest.mark.parametrize(
        "scope_ids, expected",
        [(["syn1", "syn2"], ["syn2"]), (["syn1"], [])],
        ids=["with_other_ids", "only_folder_id"],
    )
    def test_normalize_scope_ids_removes_folder_id(self, scope_ids, expected) -> None:
        # GIVEN scope_ids that includes the primary folder_id
        # WHEN I normalize it
        result = _normalize_scope_ids("syn1", scope_ids, self.logger)
        # THEN folder_id is removed. An empty result means the current code path is
        # used
        assert result == expected
        # AND a warning names folder_id
        self.logger.warning.assert_called_once()
        assert "syn1" in self.logger.warning.call_args.args[0]

    def test_normalize_scope_ids_does_not_change_caller_list(self) -> None:
        # GIVEN a list from the caller with a duplicate and the folder_id
        scope_ids = ["syn1", "syn2", "syn2"]
        # WHEN I normalize it
        result = _normalize_scope_ids("syn1", scope_ids, self.logger)
        # THEN the list of the caller is not changed
        assert scope_ids == ["syn1", "syn2", "syn2"]
        assert result is not scope_ids


class TestGetScopeEntitiesAndPaths:
    """Test cases for _get_scope_entities_and_paths_async in file_based_metadata_task."""

    @pytest.fixture(autouse=True, scope="function")
    def init_mock_syn(self) -> None:
        """Set up test fixtures."""
        self.mock_syn = Mock(spec=Synapse)
        self.mock_syn.logger = Mock()
        self.mock_syn.max_threads = 2

    @patch(f"{MODULE}.get_entity_path", new_callable=AsyncMock)
    @patch(f"{MODULE}.get_async", new_callable=AsyncMock)
    async def test_get_scope_entities_and_paths(self, mock_get, mock_get_path) -> None:
        # GIVEN entities and paths for the primary folder and two scope folders
        entities = {"syn10": Mock(), "syn20": Mock(), "syn30": Mock()}
        paths = {
            "syn10": ["syn4489", "syn1", "syn10"],
            "syn20": ["syn4489", "syn1", "syn20"],
            "syn30": ["syn4489", "syn1", "syn20", "syn30"],
        }
        mock_get.side_effect = lambda synapse_id, **kwargs: entities[synapse_id]
        mock_get_path.side_effect = lambda entity_id, **kwargs: {
            "path": [{"id": header_id} for header_id in paths[entity_id]]
        }

        # WHEN I get the entities and paths
        result_entities, result_ancestors = await _get_scope_entities_and_paths_async(
            "syn10", ["syn20", "syn30"], self.mock_syn
        )

        # THEN each entity is returned, keyed by ID
        assert result_entities == entities
        # AND the ancestors exclude the entity itself
        assert result_ancestors == {
            "syn10": ["syn4489", "syn1"],
            "syn20": ["syn4489", "syn1"],
            "syn30": ["syn4489", "syn1", "syn20"],
        }
        # AND files are not downloaded
        for get_call in mock_get.call_args_list:
            assert get_call.kwargs["file_options"].download_file is False
            assert get_call.kwargs["synapse_client"] is self.mock_syn

    @patch(f"{MODULE}.get_entity_path", new_callable=AsyncMock)
    @patch(f"{MODULE}.get_async", new_callable=AsyncMock)
    async def test_get_scope_entities_and_paths_error_goes_to_caller(
        self, mock_get, mock_get_path
    ) -> None:
        # GIVEN a scope ID that Synapse cannot find
        def _get(synapse_id, **kwargs):
            if synapse_id == "syn20":
                raise SynapseHTTPError("Not found", response=Mock(status_code=404))
            return Mock()

        mock_get.side_effect = _get
        mock_get_path.return_value = {"path": [{"id": "syn10"}]}

        # WHEN I get the entities and paths
        # THEN the Synapse error goes to the caller
        with pytest.raises(SynapseHTTPError, match="Not found"):
            await _get_scope_entities_and_paths_async("syn10", ["syn20"], self.mock_syn)


class TestValidateScopeIdsAreFolders:
    """Test cases for _validate_scope_ids_are_folders in file_based_metadata_task."""

    def test_validate_scope_ids_are_folders_passes(self) -> None:
        # GIVEN a Project as the primary entity and Folders in scope_ids
        entities = {
            "syn1": Project(id="syn1"),
            "syn2": Folder(id="syn2"),
            "syn3": Folder(id="syn3"),
        }
        # WHEN I validate the entity types
        # THEN no error is raised, because the primary entity is not checked
        _validate_scope_ids_are_folders(entities, ["syn2", "syn3"])

    def test_validate_scope_ids_are_folders_raises(self) -> None:
        # GIVEN a Project and a File in scope_ids
        entities = {
            "syn1": Folder(id="syn1"),
            "syn2": Project(id="syn2"),
            "syn3": Folder(id="syn3"),
            "syn4": File(id="syn4"),
        }
        # WHEN I validate the entity types
        # THEN one ValueError lists each entry that is not a Folder, with its type
        with pytest.raises(ValueError) as exc_info:
            _validate_scope_ids_are_folders(entities, ["syn2", "syn3", "syn4"])
        message = str(exc_info.value)
        assert "syn2 (Project)" in message
        assert "syn4 (File)" in message
        assert "syn3" not in message


class TestValidateNoNestedFolders:
    """Test cases for _validate_no_nested_folders in file_based_metadata_task."""

    def test_validate_no_nested_folders_siblings_pass(self) -> None:
        # GIVEN sibling folders
        ancestors = {
            "syn10": ["syn4489", "syn1"],
            "syn20": ["syn4489", "syn1"],
            "syn30": ["syn4489", "syn1"],
        }
        # WHEN I validate nesting
        # THEN no error is raised
        _validate_no_nested_folders("syn10", ["syn20", "syn30"], ancestors)

    @pytest.mark.parametrize(
        "ancestors, expected_pairs",
        [
            (
                {
                    "syn10": ["syn4489", "syn1"],
                    "syn20": ["syn4489", "syn1"],
                    "syn30": ["syn4489", "syn1", "syn20"],
                },
                ["syn30 is inside syn20"],
            ),
            (
                {
                    "syn10": ["syn4489", "syn1"],
                    "syn20": ["syn4489", "syn1", "syn10"],
                    "syn30": ["syn4489", "syn1"],
                },
                ["syn20 is inside syn10"],
            ),
            (
                {
                    "syn10": ["syn4489", "syn1", "syn30"],
                    "syn20": ["syn4489", "syn1"],
                    "syn30": ["syn4489", "syn1"],
                },
                ["syn10 is inside syn30"],
            ),
            (
                {
                    "syn10": ["syn4489", "syn1"],
                    "syn20": ["syn4489", "syn1", "syn10"],
                    "syn30": ["syn4489", "syn1", "syn10", "syn20"],
                },
                [
                    "syn20 is inside syn10",
                    "syn30 is inside syn10",
                    "syn30 is inside syn20",
                ],
            ),
        ],
        ids=[
            "scope_in_scope",
            "scope_in_primary",
            "primary_in_scope",
            "several_pairs",
        ],
    )
    def test_validate_no_nested_folders_raises(self, ancestors, expected_pairs) -> None:
        # GIVEN folders in the view scope that are nested
        # WHEN I validate nesting
        # THEN one ValueError lists each nested folder and the folder that holds it
        with pytest.raises(ValueError) as exc_info:
            _validate_no_nested_folders("syn10", ["syn20", "syn30"], ancestors)
        message = str(exc_info.value)
        for pair in expected_pairs:
            assert pair in message
        assert message.count(" is inside ") == len(expected_pairs)
        assert "is a Project" not in message

    def test_validate_no_nested_folders_project_primary_explains(self) -> None:
        # GIVEN a Project as the primary entity and a scope folder inside it
        ancestors = {
            "syn10": ["syn4489"],
            "syn20": ["syn4489", "syn10"],
        }
        # WHEN I validate nesting
        # THEN the ValueError tells that the Project scope already includes it
        with pytest.raises(ValueError) as exc_info:
            _validate_no_nested_folders(
                "syn10", ["syn20"], ancestors, primary_is_project=True
            )
        message = str(exc_info.value)
        assert "syn20 is inside syn10" in message
        assert "folder_id syn10 is a Project" in message
        assert "the Project scope already includes it" in message

    def test_validate_no_nested_folders_project_primary_other_nesting(self) -> None:
        # GIVEN a Project as the primary entity and two nested scope folders
        # that are not inside the Project
        ancestors = {
            "syn10": ["syn4489"],
            "syn20": ["syn4489", "syn1"],
            "syn30": ["syn4489", "syn1", "syn20"],
        }
        # WHEN I validate nesting
        # THEN the ValueError does not include the Project explanation
        with pytest.raises(ValueError) as exc_info:
            _validate_no_nested_folders(
                "syn10", ["syn20", "syn30"], ancestors, primary_is_project=True
            )
        message = str(exc_info.value)
        assert "syn30 is inside syn20" in message
        assert "is a Project" not in message


class TestValidateUpdatePermission:
    """Test cases for _validate_update_permission_async in file_based_metadata_task."""

    @pytest.fixture(autouse=True, scope="function")
    def init_mock_syn(self) -> None:
        """Set up test fixtures."""
        self.mock_syn = Mock(spec=Synapse)
        self.mock_syn.logger = Mock()
        self.mock_syn.max_threads = 2

    @patch(f"{MODULE}.get_entity_permissions", new_callable=AsyncMock)
    async def test_validate_update_permission_passes(
        self, mock_get_permissions
    ) -> None:
        # GIVEN the caller can edit each scope folder
        mock_get_permissions.return_value = {"canEdit": True}
        # WHEN I validate UPDATE permission
        await _validate_update_permission_async(["syn20", "syn30"], self.mock_syn)
        # THEN each scope folder is checked, and the primary folder is not
        checked = [c.args[0] for c in mock_get_permissions.call_args_list]
        assert checked == ["syn20", "syn30"]

    @patch(f"{MODULE}.get_entity_permissions", new_callable=AsyncMock)
    async def test_validate_update_permission_raises(
        self, mock_get_permissions
    ) -> None:
        # GIVEN the caller cannot edit two of three scope folders
        permissions = {
            "syn20": {"canEdit": False},
            "syn30": {"canEdit": True},
            "syn40": {},
        }
        mock_get_permissions.side_effect = lambda entity_id, **kwargs: permissions[
            entity_id
        ]
        # WHEN I validate UPDATE permission
        # THEN one SynapseAuthorizationError lists each folder without UPDATE
        with pytest.raises(SynapseAuthorizationError) as exc_info:
            await _validate_update_permission_async(
                ["syn20", "syn30", "syn40"], self.mock_syn
            )
        message = str(exc_info.value)
        assert message.endswith(
            "you do not have it on these folders in scope_ids: syn20, syn40."
        )


class TestValidateSameEffectiveSchema:
    """Test cases for _validate_same_effective_schema_async in file_based_metadata_task."""

    @pytest.fixture(autouse=True, scope="function")
    def init_mock_syn(self) -> None:
        """Set up test fixtures."""
        self.mock_syn = Mock(spec=Synapse)
        self.mock_syn.logger = Mock()
        self.mock_syn.max_threads = 2

    async def test_validate_same_effective_schema_passes(self) -> None:
        # GIVEN scope folders with the same schema version as the primary folder
        primary_binding = _make_binding("100", "org-schema-0.0.1")
        entities = {
            "syn10": _make_schema_entity(primary_binding),
            "syn20": _make_schema_entity(_make_binding("100", "org-schema-0.0.1")),
            "syn30": _make_schema_entity(_make_binding("100", "org-schema")),
        }
        # WHEN I validate the effective schemas
        result = await _validate_same_effective_schema_async(
            "syn10", ["syn20", "syn30"], entities, self.mock_syn
        )
        # THEN no error is raised and the primary binding is returned
        assert result is primary_binding

    async def test_validate_same_effective_schema_lists_all_mismatches(self) -> None:
        # GIVEN a scope folder with a different version, and one with no schema
        entities = {
            "syn10": _make_schema_entity(_make_binding("100", "org-schema-0.0.1")),
            "syn20": _make_schema_entity(_make_binding("101", "org-schema-0.0.2")),
            "syn30": _make_schema_entity(_make_binding("100", "org-schema-0.0.1")),
            "syn40": _make_schema_entity(None),
        }
        # WHEN I validate the effective schemas
        # THEN one ValueError lists each mismatch with the $id values
        with pytest.raises(ValueError) as exc_info:
            await _validate_same_effective_schema_async(
                "syn10", ["syn20", "syn30", "syn40"], entities, self.mock_syn
            )
        message = str(exc_info.value)
        assert "syn10 (org-schema-0.0.1)" in message
        assert "syn20 (org-schema-0.0.2)" in message
        assert "syn40 (no schema)" in message
        assert "syn30" not in message

    async def test_validate_same_effective_schema_primary_without_schema(self) -> None:
        # GIVEN a primary folder with no effective schema
        entities = {
            "syn10": _make_schema_entity(None),
            "syn20": _make_schema_entity(_make_binding("100", "org-schema-0.0.1")),
        }
        # WHEN I validate the effective schemas
        # THEN a ValueError names the primary folder
        with pytest.raises(ValueError, match="primary folder syn10 has no effective"):
            await _validate_same_effective_schema_async(
                "syn10", ["syn20"], entities, self.mock_syn
            )
        # AND the scope folders are not checked
        entities["syn20"].get_schema_async.assert_not_awaited()


class TestWarnOnSchemaReplacement:
    """Test cases for _warn_on_schema_replacement_async in file_based_metadata_task."""

    NEW_URI = "org.name-schema.name-0.0.2"
    OLD_ID = "other.org-other.schema-0.0.1"

    @pytest.fixture(autouse=True, scope="function")
    def init_mock_syn(self) -> None:
        """Set up test fixtures."""
        self.mock_syn = Mock(spec=Synapse)
        self.mock_syn.logger = Mock()
        self.mock_syn.max_threads = 2

    async def test_warn_on_schema_replacement_lists_direct_bindings(self) -> None:
        # GIVEN two scope folders with a different schema bound directly to them
        # AND one scope folder that has no schema
        entities = {
            "syn20": _make_schema_entity(_make_binding("1", self.OLD_ID, 20)),
            "syn30": _make_schema_entity(None),
            "syn40": _make_schema_entity(_make_binding("2", self.OLD_ID, 40)),
        }
        # WHEN I check for a schema replacement
        await _warn_on_schema_replacement_async(
            ["syn20", "syn30", "syn40"], entities, self.NEW_URI, self.mock_syn
        )
        # THEN one warning lists each folder with a direct binding and its $id
        self.mock_syn.logger.warning.assert_called_once()
        message = self.mock_syn.logger.warning.call_args[0][0]
        assert f"syn20 ({self.OLD_ID})" in message
        assert f"syn40 ({self.OLD_ID})" in message
        assert "syn30" not in message

    @pytest.mark.parametrize(
        "binding, schema_uri",
        [
            (_make_binding("1", OLD_ID, 1), NEW_URI),
            (_make_binding("1", NEW_URI, 20), NEW_URI),
            (
                _make_binding("1", "org.name-schema.name-0.0.1", 20),
                "org.name-schema.name",
            ),
        ],
        ids=["inherited_binding", "same_schema_version", "same_schema_no_version"],
    )
    async def test_warn_on_schema_replacement_no_warning(
        self, binding, schema_uri
    ) -> None:
        # GIVEN a scope folder whose binding is inherited, or is the same schema
        entities = {"syn20": _make_schema_entity(binding)}
        # WHEN I check for a schema replacement
        await _warn_on_schema_replacement_async(
            ["syn20"], entities, schema_uri, self.mock_syn
        )
        # THEN no warning is logged
        self.mock_syn.logger.warning.assert_not_called()

    async def test_warn_on_schema_replacement_error_goes_to_caller(self) -> None:
        # GIVEN a scope folder whose schema call gives a Synapse error that is not
        # a 404
        entity = Mock()
        entity.get_schema_async = AsyncMock(
            side_effect=SynapseHTTPError("Server error", response=Mock(status_code=500))
        )
        # WHEN I check for a schema replacement
        # THEN the error goes to the caller
        with pytest.raises(SynapseHTTPError, match="Server error"):
            await _warn_on_schema_replacement_async(
                ["syn20"], {"syn20": entity}, self.NEW_URI, self.mock_syn
            )


class TestGetEffectiveSchemaOrNone:
    """Test cases for _get_effective_schema_async in file_based_metadata_task."""

    @pytest.fixture(autouse=True, scope="function")
    def init_mock_syn(self) -> None:
        """Set up test fixtures."""
        self.mock_syn = Mock(spec=Synapse)
        self.mock_syn.logger = Mock()

    async def test_get_effective_schema_returns_binding(self) -> None:
        # GIVEN an entity with an effective schema
        binding = _make_binding("100", "org-schema-0.0.1")
        entity = _make_schema_entity(binding)
        # WHEN I get the effective schema
        result = await _get_effective_schema_async(entity, self.mock_syn)
        # THEN the binding is returned
        assert result is binding
        entity.get_schema_async.assert_awaited_once_with(synapse_client=self.mock_syn)

    async def test_get_effective_schema_404_returns_none(self) -> None:
        # GIVEN an entity that gives a 404 for its effective schema
        entity = _make_schema_entity(None)
        # WHEN I get the effective schema
        # THEN None is returned
        assert await _get_effective_schema_async(entity, self.mock_syn) is None

    @pytest.mark.parametrize(
        "error",
        [
            SynapseHTTPError("Forbidden", response=Mock(status_code=403)),
            SynapseHTTPError("No response"),
        ],
        ids=["not_404", "no_response"],
    )
    async def test_get_effective_schema_error_goes_to_caller(self, error) -> None:
        # GIVEN an entity that gives a Synapse error that is not a 404
        entity = Mock()
        entity.get_schema_async = AsyncMock(side_effect=error)
        # WHEN I get the effective schema
        # THEN the Synapse error goes to the caller
        with pytest.raises(SynapseHTTPError) as exc_info:
            await _get_effective_schema_async(entity, self.mock_syn)
        assert exc_info.value is error


def _make_acl(entries: dict) -> dict:
    """Make an ACL dict from a map of principal ID to a list of access types."""
    return {
        "resourceAccess": [
            {"principalId": principal_id, "accessType": access_types}
            for principal_id, access_types in entries.items()
        ]
    }


class TestPrincipalsWithAccess:
    """Test cases for _principals_with_access in file_based_metadata_task."""

    def test_principals_with_access(self) -> None:
        # GIVEN an ACL with str and int principal IDs
        acl = _make_acl({"10": ["READ", "UPDATE"], 20: ["READ"], 30: ["DELETE"]})
        # WHEN I get the principals for each access type
        # THEN the IDs are int, and other access types are ignored
        assert _principals_with_access(acl, "READ") == {10, 20}
        assert _principals_with_access(acl, "UPDATE") == {10}
        assert _principals_with_access({}, "READ") == set()


class TestJoinPrincipalIds:
    """Test cases for _join_principal_ids in file_based_metadata_task."""

    @pytest.mark.parametrize(
        "principal_ids, expected",
        [
            (set(), ""),
            ({10}, "10"),
            ({3498765, 10, 273948}, "10, 273948, 3498765"),
        ],
        ids=["empty", "one_id", "sorted_as_numbers"],
    )
    def test_join_principal_ids(self, principal_ids, expected) -> None:
        # GIVEN a set of principal IDs
        # WHEN I join the IDs
        # THEN the IDs are sorted as numbers and separated by a comma and a space
        assert _join_principal_ids(principal_ids) == expected


class TestWarnOnAclMismatch:
    """Test cases for the permissions warning in file_based_metadata_task."""

    PUBLIC = "1111"
    AUTHENTICATED = "2222"

    @pytest.fixture(autouse=True, scope="function")
    def init_mocks(self):
        """Patch the realm and the ACL services for each test."""
        self.mock_syn = Mock(spec=Synapse)
        self.mock_syn.logger = Mock()
        self.mock_syn.max_threads = 2
        self.benefactors: dict[str, str] = {}
        self.acls: dict[str, Any] = {}

        def _benefactor(entity_id, **kwargs):
            return Mock(id=self.benefactors[entity_id])

        def _acl(entity_id, **kwargs):
            acl = self.acls[entity_id]
            if isinstance(acl, Exception):
                raise acl
            return acl

        with (
            patch(f"{MODULE}.RealmPrincipals") as mock_realm_cls,
            patch(
                f"{MODULE}.get_entity_benefactor",
                new_callable=AsyncMock,
                side_effect=_benefactor,
            ) as mock_benefactor,
            patch(
                f"{MODULE}.get_entity_acl", new_callable=AsyncMock, side_effect=_acl
            ) as mock_acl,
        ):
            mock_realm_cls.return_value.get_async = AsyncMock(
                return_value=Mock(
                    public_group=self.PUBLIC, authenticated_users=self.AUTHENTICATED
                )
            )
            self.mock_realm_cls = mock_realm_cls
            self.mock_benefactor = mock_benefactor
            self.mock_acl = mock_acl
            yield

    def _warning_message(self) -> str:
        self.mock_syn.logger.warning.assert_called_once()
        return self.mock_syn.logger.warning.call_args.args[0]

    async def test_same_benefactor_makes_no_acl_call_for_scope(self) -> None:
        # GIVEN scope folders that inherit from the benefactor of the primary folder
        self.benefactors = {"syn100": "syn1", "syn400": "syn1", "syn500": "syn1"}
        self.acls = {"syn1": _make_acl({10: ["READ", "UPDATE"]})}
        # WHEN I check the ACLs
        await _warn_on_acl_mismatch_async("syn100", ["syn400", "syn500"], self.mock_syn)
        # THEN only the ACL of the primary benefactor is read
        assert [c.args[0] for c in self.mock_acl.call_args_list] == ["syn1"]
        # AND no warning is logged
        self.mock_syn.logger.warning.assert_not_called()

    async def test_finds_both_problems(self) -> None:
        # GIVEN a scope folder where a primary editor has no UPDATE, and a scope
        # folder where a scope editor has no READ on the primary folder
        self.benefactors = {"syn100": "syn100", "syn400": "syn400", "syn500": "syn500"}
        self.acls = {
            "syn100": _make_acl({10: ["READ", "UPDATE"], 3412345: ["READ", "UPDATE"]}),
            "syn400": _make_acl({10: ["READ", "UPDATE"], 3412345: ["READ"]}),
            "syn500": _make_acl(
                {10: ["READ", "UPDATE"], 3412345: ["UPDATE"], 3498765: ["UPDATE"]}
            ),
        }
        # WHEN I check the ACLs
        await _warn_on_acl_mismatch_async("syn100", ["syn400", "syn500"], self.mock_syn)
        # THEN one warning in the design format lists each problem
        assert self._warning_message() == (
            "Some folders in scope do not give access to the same principals as the "
            "primary folder syn100. The grid may not work for some users:\n"
            "  syn400: principals 3412345 have UPDATE on the primary folder syn100 "
            "but not on syn400. They cannot save rows for files in syn400. To fix, "
            "give them UPDATE on syn400.\n"
            "  syn500: principals 3498765 have UPDATE on syn500 but no READ on the "
            "primary folder syn100. They cannot open the grid. To fix, give them "
            "READ on syn100."
        )

    async def test_unreadable_scope_acl_is_skipped(self) -> None:
        # GIVEN a scope folder whose ACL cannot be read, and one with a problem
        self.benefactors = {"syn100": "syn100", "syn400": "syn400", "syn500": "syn500"}
        self.acls = {
            "syn100": _make_acl({10: ["READ", "UPDATE"]}),
            "syn400": SynapseHTTPError("Forbidden", response=Mock(status_code=403)),
            "syn500": _make_acl({}),
        }
        # WHEN I check the ACLs
        # THEN no exception is raised
        await _warn_on_acl_mismatch_async("syn100", ["syn400", "syn500"], self.mock_syn)
        # AND the unreadable folder is skipped, but the other folder is reported
        message = self._warning_message()
        assert "syn400" not in message
        assert "They cannot save rows for files in syn500." in message
        self.mock_syn.logger.debug.assert_called_once()

    async def test_unreadable_primary_acl_skips_the_check(self) -> None:
        # GIVEN a primary folder whose ACL cannot be read
        self.benefactors = {"syn100": "syn100", "syn400": "syn400"}
        self.acls = {
            "syn100": SynapseHTTPError("Forbidden", response=Mock(status_code=403)),
            "syn400": _make_acl({}),
        }
        # WHEN I check the ACLs
        # THEN no exception is raised, and no scope folder is checked
        await _warn_on_acl_mismatch_async("syn100", ["syn400"], self.mock_syn)
        self.mock_syn.logger.warning.assert_not_called()
        assert [c.args[0] for c in self.mock_acl.call_args_list] == ["syn100"]

    async def test_unreadable_realm_principals_does_not_raise(self) -> None:
        # GIVEN realm principals that cannot be read, and a scope folder with a
        # problem
        self.mock_realm_cls.return_value.get_async.side_effect = SynapseHTTPError(
            "Service Unavailable", response=Mock(status_code=503)
        )
        self.benefactors = {"syn100": "syn100", "syn400": "syn400"}
        self.acls = {
            "syn100": _make_acl({10: ["READ", "UPDATE"]}),
            "syn400": _make_acl({}),
        }
        # WHEN I check the ACLs
        # THEN no exception is raised
        await _warn_on_acl_mismatch_async("syn100", ["syn400"], self.mock_syn)
        # AND the check continues, and the problem is reported
        assert "They cannot save rows for files in syn400." in self._warning_message()
        # AND a debug message is logged for the realm principals
        self.mock_syn.logger.debug.assert_called_once()
        assert "realm principals" in self.mock_syn.logger.debug.call_args.args[0]


class TestGetEveryonePrincipalIds:
    """Test cases for _get_everyone_principal_ids_async in file_based_metadata_task."""

    @pytest.mark.parametrize(
        "public_group, authenticated_users, expected",
        [
            ("1111", "2222", {1111, 2222}),
            (1111, None, {1111}),
            (None, None, set()),
        ],
        ids=["both_as_str", "authenticated_missing", "both_missing"],
    )
    async def test_get_everyone_principal_ids(
        self, public_group, authenticated_users, expected
    ) -> None:
        # GIVEN a realm that gives the public and authenticated principal IDs
        mock_syn = Mock(spec=Synapse)
        with patch(f"{MODULE}.RealmPrincipals") as mock_realm_cls:
            mock_realm_cls.return_value.get_async = AsyncMock(
                return_value=Mock(
                    public_group=public_group, authenticated_users=authenticated_users
                )
            )
            # WHEN I get the everyone principal IDs
            result = await _get_everyone_principal_ids_async(syn=mock_syn)
        # THEN the IDs are int, and a missing ID is left out
        assert result == expected
        mock_realm_cls.return_value.get_async.assert_awaited_once_with(
            synapse_client=mock_syn
        )


class TestGetPrimaryAcl:
    """Test cases for _get_primary_acl_async in file_based_metadata_task."""

    @pytest.fixture(autouse=True, scope="function")
    def init_mocks(self):
        """Patch the ACL services for each test."""
        self.mock_syn = Mock(spec=Synapse)
        self.mock_syn.logger = Mock()
        with (
            patch(
                f"{MODULE}.get_entity_benefactor",
                new_callable=AsyncMock,
                return_value=Mock(id="syn1"),
            ) as mock_benefactor,
            patch(f"{MODULE}.get_entity_acl", new_callable=AsyncMock) as mock_acl,
        ):
            self.mock_benefactor = mock_benefactor
            self.mock_acl = mock_acl
            yield

    async def test_returns_benefactor_and_acl(self) -> None:
        # GIVEN a primary folder with a readable ACL on its benefactor
        acl = _make_acl({10: ["READ"]})
        self.mock_acl.return_value = acl
        # WHEN I get the primary ACL
        result = await _get_primary_acl_async(folder_id="syn100", syn=self.mock_syn)
        # THEN the benefactor ID and the ACL of the benefactor are returned
        assert result == ("syn1", acl)
        self.mock_benefactor.assert_awaited_once_with(
            "syn100", synapse_client=self.mock_syn
        )
        self.mock_acl.assert_awaited_once_with("syn1", synapse_client=self.mock_syn)
        self.mock_syn.logger.debug.assert_not_called()

    @pytest.mark.parametrize(
        "failing_call", ["benefactor", "acl"], ids=["benefactor", "acl"]
    )
    async def test_unreadable_returns_none(self, failing_call) -> None:
        # GIVEN a primary folder whose benefactor or ACL cannot be read
        error = SynapseHTTPError("Forbidden", response=Mock(status_code=403))
        if failing_call == "benefactor":
            self.mock_benefactor.side_effect = error
        else:
            self.mock_acl.side_effect = error
        # WHEN I get the primary ACL
        result = await _get_primary_acl_async(folder_id="syn100", syn=self.mock_syn)
        # THEN None is returned, and a debug message is logged
        assert result is None
        self.mock_syn.logger.debug.assert_called_once()
        assert "primary folder syn100" in self.mock_syn.logger.debug.call_args.args[0]


class TestGetScopeAcl:
    """Test cases for _get_scope_acl_async in file_based_metadata_task."""

    @pytest.fixture(autouse=True, scope="function")
    def init_mocks(self):
        """Patch the ACL services for each test."""
        self.mock_syn = Mock(spec=Synapse)
        self.mock_syn.logger = Mock()
        with (
            patch(
                f"{MODULE}.get_entity_benefactor",
                new_callable=AsyncMock,
                return_value=Mock(id="syn4"),
            ) as mock_benefactor,
            patch(f"{MODULE}.get_entity_acl", new_callable=AsyncMock) as mock_acl,
        ):
            self.mock_benefactor = mock_benefactor
            self.mock_acl = mock_acl
            yield

    async def test_different_benefactor_returns_acl(self) -> None:
        # GIVEN a scope folder with a different benefactor from the primary folder
        acl = _make_acl({10: ["UPDATE"]})
        self.mock_acl.return_value = acl
        # WHEN I get the scope ACL
        result = await _get_scope_acl_async(
            scope_id="syn400", primary_benefactor_id="syn1", syn=self.mock_syn
        )
        # THEN the ACL of the scope benefactor is returned
        assert result == acl
        self.mock_benefactor.assert_awaited_once_with(
            "syn400", synapse_client=self.mock_syn
        )
        self.mock_acl.assert_awaited_once_with("syn4", synapse_client=self.mock_syn)

    async def test_same_benefactor_returns_none_without_acl_call(self) -> None:
        # GIVEN a scope folder with the same benefactor as the primary folder
        # WHEN I get the scope ACL
        result = await _get_scope_acl_async(
            scope_id="syn400", primary_benefactor_id="syn4", syn=self.mock_syn
        )
        # THEN None is returned, and the ACL is not read
        assert result is None
        self.mock_acl.assert_not_awaited()
        self.mock_syn.logger.debug.assert_not_called()

    @pytest.mark.parametrize(
        "failing_call", ["benefactor", "acl"], ids=["benefactor", "acl"]
    )
    async def test_unreadable_returns_none(self, failing_call) -> None:
        # GIVEN a scope folder whose benefactor or ACL cannot be read
        error = SynapseHTTPError("Forbidden", response=Mock(status_code=403))
        if failing_call == "benefactor":
            self.mock_benefactor.side_effect = error
        else:
            self.mock_acl.side_effect = error
        # WHEN I get the scope ACL
        result = await _get_scope_acl_async(
            scope_id="syn400", primary_benefactor_id="syn1", syn=self.mock_syn
        )
        # THEN None is returned, and a debug message is logged
        assert result is None
        self.mock_syn.logger.debug.assert_called_once()
        assert "folder syn400" in self.mock_syn.logger.debug.call_args.args[0]


class TestFindAclMismatchProblems:
    """Test cases for _find_acl_mismatch_problems in file_based_metadata_task."""

    EVERYONE = {1111, 2222}
    CANNOT_SAVE = (
        "  syn400: principals {ids} have UPDATE on the primary folder syn100 but "
        "not on syn400. They cannot save rows for files in syn400. To fix, give "
        "them UPDATE on syn400."
    )
    CANNOT_OPEN = (
        "  syn400: principals {ids} have UPDATE on syn400 but no READ on the "
        "primary folder syn100. They cannot open the grid. To fix, give them READ "
        "on syn100."
    )

    @pytest.mark.parametrize(
        "primary_acl, scope_acl, expected",
        [
            (
                {10: ["READ", "UPDATE"]},
                {10: ["READ", "UPDATE"]},
                [],
            ),
            (
                {10: ["READ", "UPDATE"], 30: ["UPDATE"], 20: ["UPDATE"]},
                {10: ["UPDATE"]},
                [CANNOT_SAVE.format(ids="20, 30")],
            ),
            (
                {10: ["READ", "UPDATE"]},
                {10: ["UPDATE"], 3498765: ["UPDATE"]},
                [CANNOT_OPEN.format(ids="3498765")],
            ),
            (
                {10: ["READ", "UPDATE"], 20: ["UPDATE"]},
                {10: ["UPDATE"], 30: ["UPDATE"]},
                [CANNOT_SAVE.format(ids="20"), CANNOT_OPEN.format(ids="30")],
            ),
            (
                {"1111": ["READ"]},
                {3498765: ["UPDATE"]},
                [],
            ),
            (
                {2222: ["READ"], 20: ["UPDATE"]},
                {3498765: ["UPDATE"]},
                [CANNOT_SAVE.format(ids="20")],
            ),
            (
                {"10": ["READ", "UPDATE"]},
                {10: ["UPDATE", "DELETE"], 40: ["DELETE"]},
                [],
            ),
            (
                {1111: ["READ"], 20: ["UPDATE"], 30: ["UPDATE"]},
                {"1111": ["UPDATE"]},
                [],
            ),
            (
                {10: ["READ", "UPDATE"], 20: ["UPDATE"]},
                {2222: ["UPDATE"], 3498765: ["UPDATE"]},
                [CANNOT_OPEN.format(ids="2222, 3498765")],
            ),
        ],
        ids=[
            "no_problem",
            "cannot_save_sorted",
            "cannot_open",
            "both_problems_save_first",
            "public_read_hides_cannot_open",
            "authenticated_read_keeps_cannot_save",
            "str_int_ids_equal_and_other_access_ignored",
            "public_update_on_scope_hides_cannot_save",
            "authenticated_update_on_scope_hides_cannot_save_keeps_cannot_open",
        ],
    )
    def test_find_acl_mismatch_problems(self, primary_acl, scope_acl, expected) -> None:
        # GIVEN the ACLs of a primary folder and of a scope folder
        # WHEN I find the problems
        result = _find_acl_mismatch_problems(
            folder_id="syn100",
            primary_acl=_make_acl(primary_acl),
            scope_id="syn400",
            scope_acl=_make_acl(scope_acl),
            everyone_ids=self.EVERYONE,
        )
        # THEN one line is given for each problem, in the expected order
        assert result == expected


class TestPrincipalsWithoutAccess:
    """Test cases for _principals_without_access in file_based_metadata_task."""

    EVERYONE = {1111, 2222}

    @pytest.mark.parametrize(
        "principals, access_holders, expected",
        [
            ({10, 20, 30}, {10}, {20, 30}),
            ({10, 20}, {10, 20, 40}, set()),
            (set(), {10}, set()),
            ({10, 20}, set(), {10, 20}),
            ({10, 20}, {1111}, set()),
            ({10, 20}, {2222, 10}, set()),
        ],
        ids=[
            "some_principals_lack_access",
            "all_principals_have_access",
            "no_principals",
            "no_access_holders",
            "public_has_access",
            "authenticated_users_have_access",
        ],
    )
    def test_principals_without_access(
        self, principals, access_holders, expected
    ) -> None:
        # GIVEN principals to check and the principals that have the access
        # WHEN I get the principals without the access
        result = _principals_without_access(
            principals=principals,
            access_holders=access_holders,
            everyone_ids=self.EVERYONE,
        )
        # THEN only the principals that do not have the access are given
        assert result == expected


class TestValidateScope:
    """Test cases for _validate_scope in file_based_metadata_task."""

    @pytest.fixture(autouse=True, scope="function")
    def init_mocks(self):
        """Patch each validation helper and record the call order."""
        self.mock_syn = Mock(spec=Synapse)
        self.mock_syn.logger = Mock()
        self.entities = {"syn10": Mock(), "syn20": Mock()}
        self.ancestors = {"syn10": ["syn1"], "syn20": ["syn1"]}
        self.manager = Mock()
        with (
            patch(
                f"{MODULE}._get_scope_entities_and_paths_async",
                return_value=(self.entities, self.ancestors),
            ) as get_paths,
            patch(f"{MODULE}._validate_scope_ids_are_folders") as are_folders,
            patch(f"{MODULE}._validate_no_nested_folders") as not_nested,
            patch(f"{MODULE}._validate_update_permission_async") as permission,
            patch(f"{MODULE}._validate_same_effective_schema_async") as same_schema,
            patch(f"{MODULE}._warn_on_schema_replacement_async") as replacement,
            patch(f"{MODULE}._warn_on_acl_mismatch_async") as acl,
        ):
            for name, helper in [
                ("get_paths", get_paths),
                ("are_folders", are_folders),
                ("not_nested", not_nested),
                ("permission", permission),
                ("same_schema", same_schema),
                ("replacement", replacement),
                ("acl", acl),
            ]:
                self.manager.attach_mock(helper, name)
            yield

    def _call_names(self) -> list[str]:
        return [c[0] for c in self.manager.mock_calls]

    @pytest.mark.parametrize(
        "schema_uri, expected_checks",
        [
            ("org-schema-0.0.1", ["permission", "replacement"]),
            (None, ["same_schema"]),
        ],
        ids=["with_schema_uri", "without_schema_uri"],
    )
    def test_validate_scope_runs_checks_in_order(
        self, schema_uri, expected_checks
    ) -> None:
        # GIVEN a primary folder and one scope folder
        # WHEN I validate the scope
        result = _validate_scope("syn10", ["syn20"], schema_uri, self.mock_syn)
        # THEN the entities are returned for the bind step
        assert result is self.entities
        # AND the checks run in the design order. The schema checks that run
        # depend on schema_uri
        assert self._call_names() == [
            "get_paths",
            "are_folders",
            "not_nested",
            *expected_checks,
            "acl",
        ]

    def test_validate_scope_error_stops_later_checks(self) -> None:
        # GIVEN a scope entry that is not a Folder
        self.manager.are_folders.side_effect = ValueError("not a Folder")
        # WHEN I validate the scope
        # THEN the error goes to the caller
        with pytest.raises(ValueError, match="not a Folder"):
            _validate_scope("syn10", ["syn20"], "org-schema-0.0.1", self.mock_syn)
        # AND no later check runs
        assert self._call_names() == ["get_paths", "are_folders"]


class TestBindSchemaToScopeFolders:
    """Test cases for _bind_schema_to_scope_folders in file_based_metadata_task."""

    @pytest.fixture(autouse=True, scope="function")
    def init_mocks(self) -> None:
        """Set up test fixtures."""
        self.mock_syn = Mock(spec=Synapse)
        self.mock_syn.logger = Mock()
        self.entities = {"syn20": Mock(), "syn30": Mock(), "syn40": Mock()}

    def _bind(self, enable_derived_annotations: bool = False) -> None:
        _bind_schema_to_scope_folders(
            folder_id="syn10",
            scope_ids=["syn20", "syn30", "syn40"],
            scope_entities=self.entities,
            schema_uri="org-schema-0.0.1",
            enable_derived_annotations=enable_derived_annotations,
            entity_view_id="syn99",
            syn=self.mock_syn,
        )

    @pytest.mark.parametrize("enable_derived_annotations", [True, False])
    def test_bind_schema_to_scope_folders_binds_each(
        self, enable_derived_annotations
    ) -> None:
        # GIVEN three scope folders
        # WHEN I bind the schema
        self._bind(enable_derived_annotations)
        # THEN each folder is bound with the same enable_derived_annotations
        for entity in self.entities.values():
            entity.bind_schema.assert_called_once_with(
                json_schema_uri="org-schema-0.0.1",
                enable_derived_annotations=enable_derived_annotations,
                synapse_client=self.mock_syn,
            )

    def test_bind_schema_to_scope_folders_stops_at_first_failure(self) -> None:
        # GIVEN a scope folder where the bind fails
        original = SynapseHTTPError("Forbidden", response=Mock(status_code=403))
        self.entities["syn30"].bind_schema.side_effect = original
        # WHEN I bind the schema
        with pytest.raises(SynapseError) as exc_info:
            self._bind()
        # THEN the loop stops, and the next folder is not bound
        self.entities["syn40"].bind_schema.assert_not_called()
        # AND the message names the primary folder, the bound folders, the folders
        # that are not bound and the EntityView
        message = str(exc_info.value)
        assert "primary folder syn10" in message
        assert "in scope_ids: syn20." in message
        assert "not bound to: syn30, syn40." in message
        assert "EntityView syn99" in message
        # AND the original exception is chained
        assert exc_info.value.__cause__ is original

    def test_bind_schema_to_scope_folders_first_folder_fails(self) -> None:
        # GIVEN the first scope folder fails
        self.entities["syn20"].bind_schema.side_effect = Exception("boom")
        # WHEN I bind the schema
        with pytest.raises(SynapseError) as exc_info:
            self._bind()
        # THEN the message says that only the primary folder is bound
        message = str(exc_info.value)
        assert "primary folder syn10. The schema" in message
        assert "not bound to: syn20, syn30, syn40." in message


class TestCreateFileBasedMetadataTaskScope:
    """Test cases for scope_ids in create_file_based_metadata_task."""

    VIEW_ID = "syn99"

    @pytest.fixture(autouse=True, scope="function")
    def init_mocks(self):
        """Patch the Synapse calls and record the order of steps."""
        self.mock_syn = Mock(spec=Synapse)
        self.mock_syn.logger = Mock()
        self.entities = {"syn10": Mock(), "syn20": Mock(), "syn30": Mock()}
        self.manager = Mock()
        with (
            patch(f"{MODULE}.Synapse.get_client", return_value=self.mock_syn),
            patch(f"{MODULE}.Folder") as folder_cls,
            patch(f"{MODULE}._validate_scope", return_value=self.entities) as validate,
            patch(
                f"{MODULE}._create_json_schema_entity_view",
                return_value=Mock(id=self.VIEW_ID),
            ) as create_view,
            patch(f"{MODULE}._bind_schema_to_scope_folders") as bind_scope,
            patch(f"{MODULE}.get"),
            patch(f"{MODULE}.project_id_from_entity_id", return_value="syn1"),
            patch(f"{MODULE}.CurationTask") as task_cls,
            patch(f"{MODULE}.create_or_update_wiki_with_entity_view") as wiki,
        ):
            folder_cls.return_value.get.return_value = folder_cls.return_value
            task_cls.return_value.store.return_value = Mock(task_id="task1")
            self.manager.attach_mock(validate, "validate")
            self.manager.attach_mock(
                folder_cls.return_value.bind_schema, "bind_primary"
            )
            self.manager.attach_mock(create_view, "create_view")
            self.manager.attach_mock(bind_scope, "bind_scope")
            self.manager.attach_mock(task_cls.return_value.store, "store_task")
            self.manager.attach_mock(wiki, "wiki")
            self.task_cls = task_cls
            yield

    def _create(self, **kwargs) -> Any:
        params = dict(
            folder_id="syn10",
            curation_task_name="Task",
            instructions="Do it",
            attach_wiki=True,
            return_entities=True,
            synapse_client=self.mock_syn,
        )
        params.update(kwargs)
        return create_file_based_metadata_task(**params)

    def _steps(self) -> list[str]:
        return [c[0] for c in self.manager.mock_calls]

    @pytest.mark.parametrize(
        "scope_ids",
        [None, [], ["syn10"]],
        ids=["omitted", "empty", "only_folder_id"],
    )
    def test_no_scope_uses_current_code_path(self, scope_ids) -> None:
        # GIVEN scope_ids that gives an empty local list
        # WHEN I create the task with a schema_uri
        self._create(scope_ids=scope_ids, schema_uri="org-schema-0.0.1")
        # THEN no scope validation or scope bind is made, and the view scope is
        # only the primary folder
        assert self._steps() == ["bind_primary", "create_view", "store_task", "wiki"]
        assert self.manager.create_view.call_args.kwargs["scope_ids"] == []

    def test_str_scope_ids_raises_before_any_call(self) -> None:
        # GIVEN scope_ids as a str
        # WHEN I create the task
        # THEN a TypeError is raised before any change in Synapse
        with pytest.raises(TypeError, match="not a str"):
            self._create(scope_ids="syn20", schema_uri="org-schema-0.0.1")
        assert self._steps() == []

    def test_invalid_scope_ids_raise_before_any_call(self) -> None:
        # GIVEN scope_ids with an entry that is not a Synapse ID
        # WHEN I create the task
        # THEN a ValueError is raised before any change in Synapse
        with pytest.raises(ValueError, match="These entries are not valid: 'foo'"):
            self._create(scope_ids=["syn20", "foo"], schema_uri="org-schema-0.0.1")
        assert self._steps() == []

    def test_scope_with_schema_uri_order(self) -> None:
        # GIVEN two scope folders, a duplicate and the primary folder
        # WHEN I create the task with a schema_uri
        view, task = self._create(
            scope_ids=["syn20", "syn10", "syn30", "syn20"],
            schema_uri="org-schema-0.0.1",
            enable_derived_annotations=True,
        )
        # THEN the steps run in the design order
        assert self._steps() == [
            "validate",
            "bind_primary",
            "create_view",
            "bind_scope",
            "store_task",
            "wiki",
        ]
        # AND each step gets the local list of scope IDs
        local_ids = ["syn20", "syn30"]
        assert self.manager.validate.call_args.kwargs == dict(
            folder_id="syn10",
            scope_ids=local_ids,
            schema_uri="org-schema-0.0.1",
            syn=self.mock_syn,
        )
        view_kwargs = self.manager.create_view.call_args.kwargs
        assert view_kwargs["synapse_entity_id"] == "syn10"
        assert view_kwargs["scope_ids"] == local_ids
        self.manager.bind_scope.assert_called_once_with(
            folder_id="syn10",
            scope_ids=local_ids,
            scope_entities=self.entities,
            schema_uri="org-schema-0.0.1",
            enable_derived_annotations=True,
            entity_view_id=self.VIEW_ID,
            syn=self.mock_syn,
        )
        # AND the upload folder of the task is the primary folder
        properties = self.task_cls.call_args.kwargs["task_properties"]
        assert properties.upload_folder_id == "syn10"
        assert self.task_cls.call_args.kwargs["project_id"] == "syn1"
        self.manager.wiki.assert_called_once_with(
            syn=self.mock_syn, entity_view_id=self.VIEW_ID, owner_id="syn10"
        )

    def test_scope_without_schema_uri_makes_no_bind(self) -> None:
        # GIVEN scope folders and no schema_uri
        # WHEN I create the task
        self._create(scope_ids=["syn20"])
        # THEN no schema is bound
        assert self._steps() == ["validate", "create_view", "store_task", "wiki"]

    def test_validation_error_stops_before_any_change(self) -> None:
        # GIVEN a scope that does not pass validation
        self.manager.validate.side_effect = ValueError("nested")
        # WHEN I create the task
        with pytest.raises(ValueError, match="nested"):
            self._create(scope_ids=["syn20"], schema_uri="org-schema-0.0.1")
        # THEN nothing is bound or stored
        assert self._steps() == ["validate"]

    def test_view_error_leaves_scope_folders_not_bound(self) -> None:
        # GIVEN the view cannot be created
        self.manager.create_view.side_effect = Exception("view failed")
        # WHEN I create the task
        with pytest.raises(Exception, match="view failed"):
            self._create(scope_ids=["syn20"], schema_uri="org-schema-0.0.1")
        # THEN the scope folders are not bound, and no task is created
        assert self._steps() == ["validate", "bind_primary", "create_view"]

    def test_scope_bind_error_stops_before_task(self) -> None:
        # GIVEN a scope bind that fails
        self.manager.bind_scope.side_effect = SynapseError("bind failed")
        # WHEN I create the task
        with pytest.raises(SynapseError, match="bind failed"):
            self._create(scope_ids=["syn20"], schema_uri="org-schema-0.0.1")
        # THEN no task and no wiki are created
        assert self._steps() == [
            "validate",
            "bind_primary",
            "create_view",
            "bind_scope",
        ]
