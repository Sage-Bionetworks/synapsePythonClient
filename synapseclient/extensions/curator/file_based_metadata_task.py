"""
Create a file view and CurationTask for schema-bound folders following the file-based metadata workflow.

This module provides library functions for creating file-based metadata curation tasks
in Synapse, including EntityView creation, CurationTask setup, and Wiki attachment.
"""

import asyncio
from collections import OrderedDict
from collections.abc import Coroutine
from typing import Any, Optional, Tuple, Union

from synapseclient import Synapse  # type: ignore
from synapseclient import Wiki  # type: ignore
from synapseclient.api.entity_services import (
    get_entity_acl,
    get_entity_benefactor,
    get_entity_path,
    get_entity_permissions,
)
from synapseclient.core.async_utils import wrap_async_to_sync
from synapseclient.core.exceptions import (  # type: ignore
    SynapseAuthorizationError,
    SynapseError,
    SynapseHTTPError,
)
from synapseclient.core.utils import is_synapse_id_str
from synapseclient.extensions.curator.utils import (
    project_id_from_entity_id,
    resolve_column_order_list,
    validate_column_order_list,
)
from synapseclient.models import (  # type: ignore
    AuthorizationMode,
    Column,
    ColumnType,
    EntityView,
    Folder,
    JSONSchema,
    Project,
    RealmPrincipals,
    ViewTypeMask,
)
from synapseclient.models.curation import CurationTask, FileBasedMetadataTaskProperties
from synapseclient.models.mixins import JSONSchemaBinding
from synapseclient.operations import FileOptions, get, get_async

TYPE_DICT = {
    "string": ColumnType.MEDIUMTEXT,
    "number": ColumnType.DOUBLE,
    "integer": ColumnType.INTEGER,
    "boolean": ColumnType.BOOLEAN,
}

LIST_TYPE_DICT = {
    "string": ColumnType.STRING_LIST,
    "integer": ColumnType.INTEGER_LIST,
    "boolean": ColumnType.BOOLEAN_LIST,
}


def _create_json_schema_entity_view(
    synapse_entity_id: str,
    entity_view_name: str = "JSON Schema view",
    view_type_mask: Union[int, ViewTypeMask] = ViewTypeMask.FILE,
    column_order: list[str] | None = None,
    syn: Optional[Synapse] = None,
    *,
    scope_ids: list[str] | None = None,
) -> EntityView:
    """
    Creates a Synapse entity view based on a JSON Schema that is bound to a Synapse
    entity and returns the stored EntityView object.

    The view is stored in synapse_entity_id. The columns come only from the JSON
    Schema of synapse_entity_id. The view scope is synapse_entity_id plus each entry
    in scope_ids.

    Arguments:
        synapse_entity_id: The ID of the entity in Synapse to bind the JSON Schema to
        entity_view_name: The name the crated entity view will have
        view_type_mask: The view type mask for the EntityView. Defaults to
            ViewTypeMask.FILE. Additional types can be added using bitwise OR
            (e.g., ViewTypeMask.FILE | ViewTypeMask.DOCKER). Accepts either a
            ViewTypeMask enum member or its raw integer value.
        column_order: Optional list of column names to place immediately after the
            pinned name and id columns, in the order given. Remaining columns keep
            their existing relative order.
        syn: A Synapse object thats been logged in
        scope_ids: Optional list of more container IDs to add to the view scope.
            The caller must validate them first. If None or empty, the view scope is
            only synapse_entity_id.

    Returns:
        The created EntityView object

    Raises:
        ValueError: If synapse_entity_id is not a Folder or a Project, or if
            column_order is malformed or names a column that is not present on the
            created EntityView.
    """
    entity = get(
        file_options=FileOptions(download_file=False),
        synapse_id=synapse_entity_id,
        synapse_client=syn,
    )
    if not isinstance(entity, (Folder, Project)):
        raise ValueError(
            f"A JSON Schema can only be read from a Folder or a Project, but "
            f"{synapse_entity_id} is a {type(entity).__name__}."
        )
    jsb = entity.get_schema(synapse_client=syn)
    version_info = jsb.json_schema_version_info
    schema = JSONSchema(version_info.schema_name, version_info.organization_name)
    body = schema.get_body(version=version_info.semantic_version, synapse_client=syn)
    columns = _create_columns_from_json_schema(body)
    view = EntityView(
        name=entity_view_name,
        parent_id=synapse_entity_id,
        scope_ids=[synapse_entity_id] + list(scope_ids or []),
        view_type_mask=view_type_mask,
        columns=columns,
    ).store(synapse_client=syn)

    try:
        available_columns = list(view.columns.keys())
        ordered_columns = resolve_column_order_list(
            available_columns=available_columns,
            pinned_columns=["name", "id"],
            requested_columns=column_order,
        )
        view.columns = OrderedDict(
            (column, view.columns[column]) for column in ordered_columns
        )
    except ValueError:
        try:
            view.delete(synapse_client=syn)
        except Exception:
            Synapse.get_client(synapse_client=syn).logger.exception(
                f"Could not delete the created EntityView {view.id}. Delete it "
                "yourself, either from the Synapse web UI, or with the Python "
                f"client: EntityView(id='{view.id}').delete()"
            )
        raise
    view.store(synapse_client=syn)
    return view


def create_or_update_wiki_with_entity_view(
    syn: Synapse,
    entity_view_id: str,
    owner_id: str,
    title: Optional[str] = None,
) -> Wiki:
    """
    Creates or updates a Wiki for an entity if the wiki exists or not.
    An EntityView query is added to the wiki markdown

    This functionality is needed only temporarily. See note at top of module.

    Args:
        syn: A Synapse object thats been logged in
        entity_view_id: The Synapse id of the EntityView for the query
        owner_id: The ID of the entity in Synapse that the wiki will be created/updated
        title: The (new) title of the wiki to be created/updated

    Returns:
        The created Wiki object
    """
    entity = syn.get(owner_id)

    try:
        wiki = syn.getWiki(entity)
    except SynapseHTTPError:
        wiki = None
    if wiki:
        return update_wiki_with_entity_view(syn, entity_view_id, owner_id, title)
    return create_entity_view_wiki(syn, entity_view_id, owner_id, title)


def create_entity_view_wiki(
    syn: Synapse,
    entity_view_id: str,
    owner_id: str,
    title: Optional[str] = None,
) -> Wiki:
    """
    Creates a wiki with a query of an entity view
    This functionality is needed only temporarily. See note at top of module.

    Args:
        syn: A Synapse object thats been logged in
        entity_view_id: The Synapse id of the entity view to make the wiki for
        owner_id: The ID of the entity in Synapse to put as owner of the wiki
        title: The title of the wiki to be created

    Returns:
        The created wiki object
    """
    content = (
        "${synapsetable?query=select %2A from "
        f"{entity_view_id}"
        "&showquery=false&tableonly=false}"
    )
    if title is None:
        title = "Entity View"
    wiki = Wiki(title=title, owner=owner_id, markdown=content)
    wiki = syn.store(wiki)
    return wiki


def update_wiki_with_entity_view(
    syn: Synapse, entity_view_id: str, owner_id: str, title: Optional[str] = None
) -> Wiki:
    """
    Updates a wiki to include a query of an entity view
    This functionality is needed only temporarily. See note at top of module.

    Args:
        syn: A Synapse object thats been logged in
        entity_view_id: The Synapse id of the entity view to make the query for
        owner_id: The ID of the entity in Synapse to put as owner of the wiki
        title: The title of the wiki to be updated

    Returns:
        The created wiki object
    """
    entity = syn.get(owner_id)
    wiki = syn.getWiki(entity)

    new_content = (
        "${synapsetable?query=select %2A from "
        f"{entity_view_id}"
        "&showquery=false&tableonly=false}"
    )

    if new_content in wiki.markdown:
        return wiki

    wiki.markdown = wiki.markdown + f"\n{new_content}"
    if title:
        wiki.title = title

    syn.store(wiki)
    return wiki


def _create_columns_from_json_schema(json_schema: dict[str, Any]) -> list[Column]:
    """Creates a list of Synapse Columns based on the JSON Schema type

    Arguments:
        json_schema: The JSON Schema in dict form

    Raises:
        ValueError: If the JSON Schema has no properties
        ValueError: If the JSON Schema properties is not a dict

    Returns:
        A list of Synapse columns based on the JSON Schema
    """
    properties = json_schema.get("properties")
    if properties is None:
        raise ValueError("The JSON Schema is missing a 'properties' field.")
    if not isinstance(properties, dict):
        raise ValueError(
            "The 'properties' field in the JSON Schema must be a dictionary."
        )
    columns = [
        _create_synapse_column_from_js_property(prop_schema, name)
        for name, prop_schema in properties.items()
    ]
    return columns


def _create_synapse_column_from_js_property(
    js_property: dict[str, Any], name: str
) -> Column:
    """
    Creates a Synapse Column based on a JSON Schema property.

    Args:
        js_property: A JSON Schema property in dict form.
        name: The name of the column.

    Returns:
        A Synapse Column based on the JSON Schema property.
    """
    column_type = _get_column_type_from_js_property(js_property)
    return Column(name=name, column_type=column_type)


def _get_column_type_from_js_property(js_property: dict[str, Any]) -> ColumnType:
    """
    Gets the Synapse column type from a JSON Schema property.
    The JSON Schema should be valid but that should not be assumed.
    If the type can not be determined ColumnType.MEDIUMTEXT will be returned.

    Args:
        js_property: A JSON Schema property in dict form.

    Returns:
        A Synapse ColumnType based on the JSON Schema type
    """
    # Enums are set as MediumText columns
    if "enum" in js_property:
        return ColumnType.MEDIUMTEXT
    if "type" in js_property:
        js_type = js_property["type"]
        # Synapse columns cannot be more than one type
        # If the JSONSchema type is a list of types, check if it's a nullable single type
        if isinstance(js_type, list):
            types = [t for t in js_type if t != "null"]
            if len(types) == 1:
                js_type = types[0]
            # If there are multiple non-null types, we cannot determine a single column type, so default to MediumText
            else:
                return ColumnType.MEDIUMTEXT
        if js_type == "array":
            return _get_list_column_type_from_js_property(js_property)
        # If there is only one JSONSChema type, return the corresponding Synapse column type,
        #  defaulting to MediumText if there is no match
        return TYPE_DICT.get(js_type, ColumnType.MEDIUMTEXT)
    # A oneOf list usually indicates that the type could be one or more different things
    # Curator extension does not create the types of JSON Schemas where this is the case
    #  but if it is present we will attempt to determine the type based on the items in the oneOf list.
    if "oneOf" in js_property and isinstance(js_property["oneOf"], list):
        return _get_column_type_from_js_one_of_list(js_property["oneOf"])
    return ColumnType.MEDIUMTEXT


def _get_column_type_from_js_one_of_list(js_one_of_list: list[Any]) -> ColumnType:
    """
    Gets the Synapse column type from a JSON Schema oneOf list.
    Items in the oneOf list should be dicts, but that should not be assumed.

    Args:
        js_one_of_list: A list of items to check for type

    Returns:
        A Synapse ColumnType based on the JSON Schema type
    """
    # items in a oneOf list should be dicts
    items = [item for item in js_one_of_list if isinstance(item, dict)]
    # Enums are always strings in Synapse tables
    if [item for item in items if "enum" in item]:
        return ColumnType.MEDIUMTEXT
    # For Synapse ColumnType we can ignore null types in JSON Schemas
    type_items = [item for item in items if "type" in item if item["type"] != "null"]
    if len(type_items) == 1:
        type_item = type_items[0]
        if type_item["type"] == "array":
            return _get_list_column_type_from_js_property(type_item)
        return TYPE_DICT.get(type_item["type"], ColumnType.MEDIUMTEXT)
    return ColumnType.MEDIUMTEXT


def _get_list_column_type_from_js_property(js_property: dict[str, Any]) -> ColumnType:
    """
    Gets the Synapse column type from a JSON Schema array property

    Args:
        js_property: A JSON Schema property in dict form.

    Returns:
        A Synapse ColumnType based on the JSON Schema type
    """
    if "items" in js_property and isinstance(js_property["items"], dict):
        # Enums are always strings in Synapse tables
        if "enum" in js_property["items"]:
            return ColumnType.STRING_LIST
        if "type" in js_property["items"]:
            return LIST_TYPE_DICT.get(
                js_property["items"]["type"], ColumnType.STRING_LIST
            )

    return ColumnType.STRING_LIST


def create_file_based_metadata_task(
    folder_id: str,
    curation_task_name: str,
    instructions: str,
    attach_wiki: bool = False,
    entity_view_name: str = "JSON Schema view",
    schema_uri: Optional[str] = None,
    enable_derived_annotations: bool = False,
    assignee_principal_id: Optional[Union[str, int]] = None,
    view_type_mask: Union[int, ViewTypeMask] = ViewTypeMask.FILE,
    authorization_mode: Optional[Union[AuthorizationMode, str]] = None,
    # TODO: https://sagebionetworks.jira.com/browse/SYNPY-1865
    # In v5.0.0 make entity-returning the default: remove the return_entities
    # parameter and change the return type to Tuple[EntityView, CurationTask].
    return_entities: bool = False,
    *,
    scope_ids: list[str] | tuple[str, ...] | None = None,
    column_order: list[str] | None = None,
    synapse_client: Optional[Synapse] = None,
) -> Union[Tuple[str, int], Tuple[EntityView, CurationTask]]:
    """
    Create a file view for a schema-bound folder using schematic.

    Example: Creating a file-based metadata curation task with schema binding
        In this example, we create an EntityView and CurationTask for file-based
        metadata curation. If a schema_uri is provided, it will be bound to the folder.

        ```python
        import synapseclient
        from synapseclient.extensions.curator import create_file_based_metadata_task
        from synapseclient.models import AuthorizationMode, ViewTypeMask

        syn = synapseclient.Synapse()
        syn.login()

        entity_view_id, task_id = create_file_based_metadata_task(
            folder_id="syn12345678",
            curation_task_name="BiospecimenMetadataTemplate",
            instructions="Please curate this metadata according to the schema requirements",
            attach_wiki=False, # Optional: show the entity view on the folder's wiki page
            entity_view_name="Biospecimen Metadata View", # Optional: name for the created entity view
            schema_uri="sage.schemas.v2571-amp.Biospecimen.schema-0.0.1", # Optional: JSON schema URI to bind to the folder
            assignee_principal_id=123456, # Optional: Assign to a user or team (can be str or int)
            view_type_mask=ViewTypeMask.FILE | ViewTypeMask.DOCKER, # Optional: include additional entity types in the view
            authorization_mode=AuthorizationMode.SOURCE_BENEFACTOR, # Optional: recommended access mode for the grid session
            synapse_client=syn, # Optional: defaults to the last created Synapse client
        )
        ```

    Example: Returning the created EntityView and CurationTask objects
        Pass return_entities=True to receive the full EntityView and CurationTask
        objects instead of their ID strings. This avoids a second round-trip to
        Synapse when you need to read or modify the created entities, and matches the
        return shape of create_record_based_metadata_task.

        ```python
        import synapseclient
        from synapseclient.extensions.curator import create_file_based_metadata_task

        syn = synapseclient.Synapse()
        syn.login()

        entity_view, curation_task = create_file_based_metadata_task(
            synapse_client=syn,
            folder_id="syn12345678",
            curation_task_name="BiospecimenMetadataTemplate",
            instructions="Please curate this metadata according to the schema requirements",
            return_entities=True,
        )
        ```

    Example: Controlling the column order of the EntityView
        Pass column_order to place specific columns immediately after the pinned name
        and id columns. You only need to name the columns you care about; every other
        column, including Synapse managed columns such as createdBy, is appended
        afterwards in its existing order.

        ```python
        import synapseclient
        from synapseclient.extensions.curator import create_file_based_metadata_task

        syn = synapseclient.Synapse()
        syn.login()

        entity_view, curation_task = create_file_based_metadata_task(
            synapse_client=syn,
            folder_id="syn12345678",
            curation_task_name="BiospecimenMetadataTemplate",
            instructions="Please curate this metadata according to the schema requirements",
            column_order=["patientId", "sampleId", "assay", "fileFormat"],
            return_entities=True,
        )

        # Resulting column order:
        # name, id, patientId, sampleId, assay, fileFormat, <remaining columns>
        ```

    Example: Creating a task that covers several folders
        &nbsp;
        Pass scope_ids to add more folders to the scope of the EntityView. The
        EntityView, the wiki and the CurationTask stay with the primary folder
        (folder_id). The schema is bound to each folder in scope_ids.

        ```python
        import synapseclient
        from synapseclient.extensions.curator import create_file_based_metadata_task

        syn = synapseclient.Synapse()
        syn.login()

        entity_view, curation_task = create_file_based_metadata_task(
            synapse_client=syn,
            folder_id="syn12345678",
            scope_ids=["syn23456789", "syn34567890"],
            curation_task_name="BiospecimenMetadataTemplate",
            instructions="Please curate this metadata according to the schema requirements",
            schema_uri="sage.schemas.v2571-amp.Biospecimen.schema-0.0.1",
            return_entities=True,
        )
        ```

    Note: Several folders in scope
        When scope_ids is given:

        - The CurationTask shows only in the project of the primary folder.
        - All uploads from the grid go to the primary folder.
        - Validation occurs before a change is made in Synapse. But there is no
          rollback: if a later step fails, schema bindings, the EntityView and
          the CurationTask can stay in Synapse. If the schema cannot be bound to a folder in
          scope_ids, the error message names the folders that are bound, the
          folders that are not bound, and the EntityView. For a failure in a
          different step, the error message does not give this list.
        - A warning is logged if a folder in scope_ids does not give UPDATE and READ
          access to the same principals as the primary folder.

    Arguments:
        folder_id: The primary Synapse Folder or Project ID. The EntityView is
            created in it, the wiki is attached to it, the CurationTask is created in
            its project, and all uploads go to it.
        curation_task_name: Name for the CurationTask (used as data_type field).
            Must be unique within the project, otherwise if it matches an existing
            CurationTask, that task will be updated with new data.
        instructions: Instructions for the curation task.
        attach_wiki: If True, add the EntityView to the folder's wiki page so
            people browsing the folder can see it (an EntityView isn't listed in
            the folder itself). Creates the wiki if the folder has none.
            Defaults to False.
        entity_view_name: Name for the created entity view (default: "JSON Schema view").
        schema_uri: Optional JSON schema URI to bind to the folder. If provided,
            the schema will be bound to the folder before creating the entity view.
            (e.g., 'sage.schemas.v2571-amp.Biospecimen.schema-0.0.1')
        enable_derived_annotations: If true, enable derived annotations. Defaults to False.
        assignee_principal_id: The principal ID of the user or team to assign to this
            curation task. Can be provided as either a string or an integer. If None
            (default), the task will be unassigned. For metadata tasks, this determines
            the owner of the grid session. Team members can all join grid sessions owned
            by their team, while user-owned grid sessions are restricted to that user only.
        view_type_mask: The view type mask for the EntityView. Defaults to
            ViewTypeMask.FILE. Additional types can be added using bitwise OR
            (e.g., ViewTypeMask.FILE | ViewTypeMask.DOCKER). Accepts either a
            ViewTypeMask enum member or its raw integer value.
        authorization_mode: Recommends who is allowed to access the curation
            grid session that a client opens for this task. The value is stored on the
            task as a suggestion; the client applies it when it creates a new session.
            Choose from:
            - SESSION_OWNER: only the person or team who owns the session can access it.
            - SOURCE_BENEFACTOR: anyone with EDIT permission on the
              data being curated can access the session. This lets editors collaborate
              in the same session without being added to a shared ownership team.
            When omitted (None, the default), no recommendation is stored and clients
            fall back to their usual behavior of finding or creating a private session
            for the current user. Changing this value after the task already exists
            resets the task's active session, so a new grid session must be opened
            before curation can continue.
        return_entities: If True, return the created EntityView and CurationTask
            objects instead of their ID strings. Defaults to False for backwards
            compatibility. The entity-returning shape will become the default in
            v5.0.0, at which point this parameter will be removed.
        scope_ids: Optional list of more Synapse Folder IDs to add to the scope of
            the EntityView. Each entry must be a Folder, and must not be inside
            another folder in the scope (folder_id or scope_ids). If folder_id is a
            Project, a folder in that Project cannot be in scope_ids, because the
            Project scope already includes it. If schema_uri is given, the schema is
            bound to each entry, and you must have UPDATE permission on each entry.
            If an entry has a different schema bound directly to it, that schema is
            replaced and a warning is logged. If schema_uri is omitted, each entry
            must have the same effective JSON Schema version as folder_id. Duplicate
            entries and folder_id are removed with a warning. If None (default),
            empty, or only folder_id, the scope is only folder_id.
        column_order: Optional list of column names placed immediately after the
            pinned name and id columns, in the order given. Columns that are not
            named keep their existing relative order and are appended afterwards, so
            you only need to list the columns that need intentional placement. The
            name and id columns always remain the two leftmost columns, so naming
            either of them here has no effect. Every name must match a column on the
            created EntityView, which includes the JSON Schema properties as well as
            the Synapse managed columns such as createdBy and modifiedOn.
        synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

    Returns:
        If return_entities is False (default): a tuple containing
          - The Synapse ID of the entity view created
          - The task ID of the curation task created

        If return_entities is True: a tuple containing
          - The created EntityView object
          - The created CurationTask object

    Raises:
        TypeError: If scope_ids is a str.
        ValueError: If required parameters are missing, if column_order is
            malformed or names a column that is not on the created EntityView, if
            an entry in scope_ids is not a Synapse ID string or has a version
            suffix, if an entry in
            scope_ids is not a Folder, if a folder in the scope is
            inside another folder in the scope, or if schema_uri is omitted and the
            folders in the scope do not have the same effective JSON Schema.
        SynapseAuthorizationError: If schema_uri is given and you do not have
            UPDATE permission on one or more folders in scope_ids.
        SynapseError: If there are issues with Synapse operations, or if the schema
            cannot be bound to a folder in scope_ids.
    """
    # Validate required parameters
    if not folder_id:
        raise ValueError("folder_id is required")
    if not curation_task_name:
        raise ValueError("curation_task_name is required")
    if not instructions:
        raise ValueError("instructions is required")
    validate_column_order_list(column_order)

    synapse_client = Synapse.get_client(synapse_client=synapse_client)

    # Step 1: make a local list of scope IDs.
    local_scope_ids = _normalize_scope_ids(
        folder_id=folder_id, scope_ids=scope_ids, logger=synapse_client.logger
    )

    # Step 2: validate the scope before a change is made in Synapse.
    scope_entities: dict[str, Any] = {}
    if local_scope_ids:
        scope_entities = _validate_scope(
            folder_id=folder_id,
            scope_ids=local_scope_ids,
            schema_uri=schema_uri,
            syn=synapse_client,
        )

    # Step 3: create and update. Bind schema to folder if schema_uri is provided
    if schema_uri:
        synapse_client.logger.info(
            f"Attempting to bind schema {schema_uri} to folder {folder_id}."
        )
        try:
            folder = Folder(folder_id).get(synapse_client=synapse_client)
            folder.bind_schema(
                json_schema_uri=schema_uri,
                enable_derived_annotations=enable_derived_annotations,
                synapse_client=synapse_client,
            )
            synapse_client.logger.info(
                f"Successfully bound schema {schema_uri} to folder {folder_id}."
            )
        except Exception as e:
            synapse_client.logger.exception(
                f"Error binding schema {schema_uri} to folder {folder_id}"
            )
            raise e

    synapse_client.logger.info("Attempting to create entity view.")
    try:
        entity_view = _create_json_schema_entity_view(
            syn=synapse_client,
            synapse_entity_id=folder_id,
            entity_view_name=entity_view_name,
            view_type_mask=view_type_mask,
            column_order=column_order,
            scope_ids=local_scope_ids,
        )
        entity_view_id = entity_view.id
    except Exception as e:
        synapse_client.logger.exception("Error creating entity view")
        raise e
    synapse_client.logger.info("Created entity view.")

    if schema_uri and local_scope_ids:
        _bind_schema_to_scope_folders(
            folder_id=folder_id,
            scope_ids=local_scope_ids,
            scope_entities=scope_entities,
            schema_uri=schema_uri,
            enable_derived_annotations=enable_derived_annotations,
            entity_view_id=entity_view_id,
            syn=synapse_client,
        )

    # Validate that the folder has an attached JSON schema
    # The curation_task_name parameter is now required and used directly for the CurationTask.

    synapse_client.logger.info("Attempting to get the attached schema.")
    try:
        entity = get(folder_id, synapse_client=synapse_client)
        entity.get_schema(synapse_client=synapse_client)
    except Exception as e:
        synapse_client.logger.exception("Error getting the attached schema.")
        raise e
    synapse_client.logger.info("Schema retrieval successful")

    # Use the provided curation_task_name (required parameter)
    task_datatype = curation_task_name

    synapse_client.logger.info(
        "Attempting to get the Synapse ID of the provided folders project."
    )

    project_id = project_id_from_entity_id(folder_id, synapse_client=synapse_client)
    synapse_client.logger.info("Got the Synapse ID of the provided folders project.")

    synapse_client.logger.info("Attempting to create the CurationTask.")
    try:
        task = CurationTask(
            data_type=task_datatype,
            project_id=project_id,
            instructions=instructions,
            assignee_principal_id=(
                str(assignee_principal_id)
                if assignee_principal_id is not None
                else None
            ),
            task_properties=FileBasedMetadataTaskProperties(
                upload_folder_id=folder_id,
                file_view_id=entity_view_id,
                suggested_authorization_mode=authorization_mode,
            ),
        ).store(synapse_client=synapse_client)
    except Exception as e:
        synapse_client.logger.exception("Error creating the CurationTask.")
        raise e
    synapse_client.logger.info("Created the CurationTask.")

    if attach_wiki:
        synapse_client.logger.info("Attempting to attach wiki.")
        try:
            create_or_update_wiki_with_entity_view(
                syn=synapse_client, entity_view_id=entity_view_id, owner_id=folder_id
            )
        except Exception as e:
            synapse_client.logger.exception("Error creating wiki")
            raise e
        synapse_client.logger.info("Wiki attached.")

    # TODO: https://sagebionetworks.jira.com/browse/SYNPY-1865
    # In v5.0.0 remove this warning and the ID-tuple return below; return
    # (entity_view, task) unconditionally.

    if return_entities:
        return (entity_view, task)

    synapse_client.logger.warning(
        "create_file_based_metadata_task will return the created EntityView and "
        "CurationTask objects instead of their ID strings starting in v5.0.0. Pass "
        "return_entities=True to opt in to the new return type early and silence this "
        "warning."
    )
    return (entity_view_id, task.task_id)


def _normalize_scope_ids(
    folder_id: str,
    scope_ids: list[str] | tuple[str, ...] | None,
    logger: Any,
) -> list[str]:
    """
    Makes a new local list of scope IDs. This function makes no API calls.

    Duplicate IDs are removed. The first occurrence of each ID and the order are
    kept. If folder_id is in scope_ids, it is removed. The list of the caller is not
    changed. IDs are compared as given: they are not changed to lower case.

    Each entry must be a Synapse ID str without a version suffix, for example
    syn123. Folders cannot have versions, so an ID such as syn123.4 is not valid.

    Arguments:
        folder_id: The ID of the primary folder.
        scope_ids: The scope IDs that the caller gave, or None.
        logger: The logger for the warnings.

    Returns:
        A new list of scope IDs, without duplicates and without folder_id. The list
        is empty if scope_ids is None or empty, or if it holds only folder_id.

    Raises:
        TypeError: If scope_ids is a str.
        ValueError: If one or more entries in scope_ids are not Synapse ID strings,
            or have a version suffix. The message lists each entry that is not
            valid.
    """
    if scope_ids is None:
        return []
    if isinstance(scope_ids, str):
        raise TypeError(
            "scope_ids must be a list of Synapse IDs, not a str. "
            'Use scope_ids=["syn123"].'
        )

    invalid_ids: list[Any] = []
    for scope_id in scope_ids:
        is_valid = is_synapse_id_str(scope_id) is not None and "." not in scope_id
        if not is_valid and scope_id not in invalid_ids:
            invalid_ids.append(scope_id)
    if invalid_ids:
        raise ValueError(
            "scope_ids must contain only Synapse IDs without a version, for "
            "example 'syn123'. Folders cannot have versions. "
            "These entries are not valid: "
            f"{', '.join(repr(scope_id) for scope_id in invalid_ids)}."
        )

    seen: set[str] = set()
    local_ids: list[str] = []
    duplicate_ids: list[str] = []
    for scope_id in scope_ids:
        if scope_id in seen:
            if scope_id not in duplicate_ids:
                duplicate_ids.append(scope_id)
            continue
        seen.add(scope_id)
        local_ids.append(scope_id)

    if duplicate_ids:
        logger.warning(
            "scope_ids has these IDs more than one time. Only the first occurrence "
            f"of each ID is used: {', '.join(duplicate_ids)}."
        )

    if folder_id in local_ids:
        local_ids.remove(folder_id)
        logger.warning(
            f"scope_ids includes the primary folder_id {folder_id}. It is removed "
            "from scope_ids. The primary folder is always in the scope."
        )

    return local_ids


def _validate_scope(
    folder_id: str,
    scope_ids: list[str],
    schema_uri: Optional[str],
    syn: Synapse,
) -> dict[str, Any]:
    """
    Runs the step 2 validation of the view scope in a sync context. This is the
    only place where the validation goes from sync to async. Refer to
    _validate_scope_async for the arguments, the return value and the exceptions.
    """
    return wrap_async_to_sync(
        _validate_scope_async(
            folder_id=folder_id, scope_ids=scope_ids, schema_uri=schema_uri, syn=syn
        )
    )


async def _validate_scope_async(
    folder_id: str,
    scope_ids: list[str],
    schema_uri: Optional[str],
    syn: Synapse,
) -> dict[str, Any]:
    """
    Runs the step 2 validation of the view scope. This function changes nothing in
    Synapse. Call it only when scope_ids is not empty.

    Arguments:
        folder_id: The ID of the primary folder.
        scope_ids: The local list of scope IDs from _normalize_scope_ids.
        schema_uri: The JSON Schema URI to bind, or None.
        syn: A Synapse object that is logged in.

    Returns:
        The entities of the primary folder and of each scope ID, keyed by ID.

    Raises:
        ValueError: If an entry in scope_ids is not a Folder, if a folder in the
            view scope is inside another one, or if schema_uri is None and the
            effective JSON Schemas do not match.
        SynapseAuthorizationError: If schema_uri is given and the caller does not
            have UPDATE permission on one or more folders in scope_ids.
    """
    syn.logger.info(f"Attempting to validate the folders in scope_ids: {scope_ids}.")
    entities, ancestors = await _get_scope_entities_and_paths_async(
        folder_id=folder_id, scope_ids=scope_ids, syn=syn
    )
    _validate_scope_ids_are_folders(entities=entities, scope_ids=scope_ids)
    _validate_no_nested_folders(
        folder_id=folder_id,
        scope_ids=scope_ids,
        ancestors=ancestors,
        primary_is_project=isinstance(entities[folder_id], Project),
    )
    if schema_uri:
        await _validate_update_permission_async(scope_ids=scope_ids, syn=syn)
        await _warn_on_schema_replacement_async(
            scope_ids=scope_ids, entities=entities, schema_uri=schema_uri, syn=syn
        )
    else:
        await _validate_same_effective_schema_async(
            folder_id=folder_id, scope_ids=scope_ids, entities=entities, syn=syn
        )
    await _warn_on_acl_mismatch_async(folder_id=folder_id, scope_ids=scope_ids, syn=syn)
    syn.logger.info("Validated the folders in scope_ids.")
    return entities


async def _gather_with_limit(
    coroutines: list[Coroutine[Any, Any, Any]], syn: Synapse
) -> list[Any]:
    """
    Runs the coroutines at the same time and gives the results in the order of the
    coroutines. Not more than 2 * syn.max_threads coroutines run at the same time.
    If a coroutine raises an exception, the exception goes to the caller.

    Arguments:
        coroutines: The coroutines to run.
        syn: A Synapse object that is logged in.

    Returns:
        The result of each coroutine, in the order of the coroutines.
    """
    semaphore = asyncio.Semaphore(max(syn.max_threads * 2, 1))

    async def _run(coroutine: Coroutine[Any, Any, Any]) -> Any:
        async with semaphore:
            return await coroutine

    return await asyncio.gather(*(_run(coroutine) for coroutine in coroutines))


async def _get_scope_entities_and_paths_async(
    folder_id: str,
    scope_ids: list[str],
    syn: Synapse,
) -> tuple[dict[str, Any], dict[str, list[str]]]:
    """
    Gets the entity and the ancestor IDs of the primary folder and of each scope ID.
    The calls for the different IDs run at the same time.

    Arguments:
        folder_id: The ID of the primary folder.
        scope_ids: The local list of scope IDs.
        syn: A Synapse object that is logged in.

    Returns:
        A tuple of two dicts, keyed by entity ID:
          - The entity of each ID.
          - The ancestor IDs of each ID, from the root to the parent. The entity
            itself is not included.
    """
    entity_ids = [folder_id] + scope_ids
    # One gather for the entity calls and the path calls, so that one limit
    # applies to all of them. The first half of the results are the entities.
    results = await _gather_with_limit(
        [
            get_async(
                synapse_id=entity_id,
                file_options=FileOptions(download_file=False),
                synapse_client=syn,
            )
            for entity_id in entity_ids
        ]
        + [get_entity_path(entity_id, synapse_client=syn) for entity_id in entity_ids],
        syn,
    )
    entity_results = results[: len(entity_ids)]
    path_results = results[len(entity_ids) :]
    entities = dict(zip(entity_ids, entity_results))
    # Each path has the headers from the root to the entity. Remove the last header
    # (the entity itself) and keep only the IDs of the ancestors.
    ancestors = {
        entity_id: [header["id"] for header in path.get("path", [])[:-1]]
        for entity_id, path in zip(entity_ids, path_results)
    }
    return entities, ancestors


def _validate_scope_ids_are_folders(
    entities: dict[str, Any], scope_ids: list[str]
) -> None:
    """
    Confirms that each entity in scope_ids is a Folder. The primary folder is not
    checked, so it can still be a Folder or a Project.

    Arguments:
        entities: The entities from _get_scope_entities_and_paths_async, keyed by ID.
        scope_ids: The local list of scope IDs.

    Raises:
        ValueError: If one or more entities in scope_ids are not a Folder. The
            message lists each ID and its type.
    """
    not_folders = [
        f"{scope_id} ({type(entities[scope_id]).__name__})"
        for scope_id in scope_ids
        if not isinstance(entities[scope_id], Folder)
    ]
    if not_folders:
        raise ValueError(
            "Each entry in scope_ids must be a Folder, but these entries are not: "
            f"{', '.join(not_folders)}."
        )


def _validate_no_nested_folders(
    folder_id: str,
    scope_ids: list[str],
    ancestors: dict[str, list[str]],
    primary_is_project: bool = False,
) -> None:
    """
    Confirms that no folder in the view scope is inside another folder in the view
    scope. The view scope is the primary folder plus each entry in scope_ids.

    Arguments:
        folder_id: The ID of the primary folder.
        scope_ids: The local list of scope IDs.
        ancestors: The ancestor IDs from
            _get_scope_entities_and_paths_async, keyed by ID.
        primary_is_project: True if folder_id is a Project. If True and a folder in
            scope_ids is inside folder_id, the message tells that the Project scope
            already includes the folder.

    Raises:
        ValueError: If one or more folders are nested. The message lists each nested
            folder and the folder in the view scope that holds it.
    """
    view_scope = [folder_id] + scope_ids
    nested_pairs = [
        f"{inner} is inside {outer}"
        for inner in view_scope
        for outer in view_scope
        if inner != outer and outer in ancestors[inner]
    ]
    if nested_pairs:
        message = (
            "A folder in the view scope must not be inside another folder in the "
            f"view scope (folder_id and scope_ids): {'; '.join(nested_pairs)}."
        )
        if primary_is_project and any(
            folder_id in ancestors[scope_id] for scope_id in scope_ids
        ):
            message += (
                f" folder_id {folder_id} is a Project. A folder in that Project "
                "cannot be in scope_ids, because the Project scope already includes it."
            )
        raise ValueError(message)


async def _validate_update_permission_async(scope_ids: list[str], syn: Synapse) -> None:
    """
    Confirms that the caller has UPDATE permission on each folder in scope_ids.
    UPDATE is necessary to bind a JSON Schema. The primary folder is not checked.
    The calls for the different folders run at the same time.

    Arguments:
        scope_ids: The local list of scope IDs.
        syn: A Synapse object that is logged in.

    Raises:
        SynapseAuthorizationError: If the caller does not have UPDATE on one or more
            folders. The message lists each folder.
    """
    all_permissions = await _gather_with_limit(
        [
            get_entity_permissions(scope_id, synapse_client=syn)
            for scope_id in scope_ids
        ],
        syn,
    )
    no_update = [
        scope_id
        for scope_id, permissions in zip(scope_ids, all_permissions)
        if not permissions.get("canEdit", False)
    ]
    if no_update:
        raise SynapseAuthorizationError(
            "UPDATE permission is necessary to bind a JSON Schema, but you do not "
            f"have it on these folders in scope_ids: {', '.join(no_update)}."
        )


async def _validate_same_effective_schema_async(
    folder_id: str,
    scope_ids: list[str],
    entities: dict[str, Any],
    syn: Synapse,
) -> JSONSchemaBinding:
    """
    Confirms that each folder in scope_ids has the same effective JSON Schema
    version (bound or inherited) as the primary folder. Only an exact match of the
    schema version ID passes. A folder with no effective schema does not match.
    The primary folder is checked first. Then the calls for the scope folders run
    at the same time.

    Arguments:
        folder_id: The ID of the primary folder.
        scope_ids: The local list of scope IDs.
        entities: The entities from _get_scope_entities_and_paths_async, keyed by ID.
        syn: A Synapse object that is logged in.

    Returns:
        The effective JSON Schema binding of the primary folder.

    Raises:
        ValueError: If the primary folder has no effective JSON Schema, or if one or
            more folders in scope_ids do not match. The message lists each folder
            that does not match, with its effective $id (or "no schema") and the $id
            of the primary folder.
        SynapseHTTPError: For a Synapse error that is not a 404.
    """
    primary_binding = await _get_effective_schema_async(entities[folder_id], syn)
    if primary_binding is None:
        raise ValueError(
            f"The primary folder {folder_id} has no effective JSON Schema. Give "
            "schema_uri, or bind a JSON Schema to the primary folder."
        )
    primary_info = primary_binding.json_schema_version_info

    # Collect each scope folder that has no effective schema, or whose effective
    # schema version is different from the version of the primary folder. The same
    # schema at a different version does not match.
    bindings = await _gather_with_limit(
        [
            _get_effective_schema_async(entities[scope_id], syn)
            for scope_id in scope_ids
        ],
        syn,
    )
    mismatches = []
    for scope_id, binding in zip(scope_ids, bindings):
        if binding is None:
            mismatches.append(f"{scope_id} (no schema)")
        elif binding.json_schema_version_info.version_id != primary_info.version_id:
            mismatches.append(f"{scope_id} ({binding.json_schema_version_info.id})")
    if mismatches:
        raise ValueError(
            "When schema_uri is omitted, each folder in scope_ids must have the same "
            f"effective JSON Schema as the primary folder {folder_id} "
            f"({primary_info.id}). These folders do not match: "
            f"{', '.join(mismatches)}."
        )
    return primary_binding


async def _warn_on_schema_replacement_async(
    scope_ids: list[str],
    entities: dict[str, Any],
    schema_uri: str,
    syn: Synapse,
) -> None:
    """
    Logs one warning if the bind step will replace a different JSON Schema that is
    bound directly to one or more folders in scope_ids. A schema that a folder
    inherits from a parent is not replaced, because the bind step adds a new
    binding to the folder and does not change the parent. This function does not
    raise an exception for a replacement. The calls for the different scope
    folders run at the same time.

    Arguments:
        scope_ids: The local list of scope IDs.
        entities: The entities from _get_scope_entities_and_paths_async, keyed by ID.
        schema_uri: The JSON Schema URI to bind.
        syn: A Synapse object that is logged in.

    Raises:
        SynapseHTTPError: For a Synapse error that is not a 404.
    """
    bindings = await _gather_with_limit(
        [
            _get_effective_schema_async(entities[scope_id], syn)
            for scope_id in scope_ids
        ],
        syn,
    )
    replaced = []
    for scope_id, binding in zip(scope_ids, bindings):
        if binding is None:
            continue
        # An inherited binding belongs to a parent, so its object_id is not the
        # ID of the scope folder.
        if str(binding.object_id) != scope_id.removeprefix("syn"):
            continue
        info = binding.json_schema_version_info
        # schema_uri can include a version or not. Without a version, a binding of
        # the same schema at any version is not a replacement.
        if schema_uri in (info.id, f"{info.organization_name}-{info.schema_name}"):
            continue
        replaced.append(f"{scope_id} ({info.id})")
    if replaced:
        syn.logger.warning(
            f"The schema {schema_uri} will replace a different JSON Schema that is "
            f"bound directly to these folders in scope_ids: {', '.join(replaced)}. "
            "Other files in these folders will be validated against the new schema."
        )


async def _get_effective_schema_async(
    entity: Any, syn: Synapse
) -> Optional[JSONSchemaBinding]:
    """
    Gets the effective JSON Schema binding of an entity.

    Arguments:
        entity: A Folder or a Project.
        syn: A Synapse object that is logged in.

    Returns:
        The effective JSON Schema binding, or None if the entity has no effective
        JSON Schema (Synapse gives a 404).

    Raises:
        SynapseHTTPError: For a Synapse error that is not a 404.
    """
    try:
        return await entity.get_schema_async(synapse_client=syn)
    except SynapseHTTPError as e:
        if e.response is not None and e.response.status_code == 404:
            return None
        raise


async def _warn_on_acl_mismatch_async(
    folder_id: str, scope_ids: list[str], syn: Synapse
) -> None:
    """
    Logs one warning if the folders in scope_ids do not give access to the same
    principals as the primary folder. This function does not raise an exception
    for a mismatch. The ACL calls for the different scope folders run at the same
    time.

    Two problems are found for each scope folder that has a different benefactor
    from the primary folder:
      - Cannot save rows: principals with UPDATE on the primary folder, but not on
        the scope folder.
      - Cannot open the grid: principals with UPDATE on the scope folder, but no
        READ on the primary folder. If the primary folder gives READ to the public
        or to all authenticated users, no principal has this problem.

    Access types other than READ and UPDATE are ignored. If an ACL or a benefactor
    cannot be read, that folder is skipped. File-level ACLs and team membership are
    not examined.

    Arguments:
        folder_id: The ID of the primary folder.
        scope_ids: The local list of scope IDs.
        syn: A Synapse object that is logged in.
    """
    primary = await _get_primary_acl_async(folder_id=folder_id, syn=syn)
    if primary is None:
        return
    primary_benefactor_id, primary_acl = primary

    everyone_ids, scope_acls = await asyncio.gather(
        _get_everyone_principal_ids_async(syn=syn),
        _gather_with_limit(
            [
                _get_scope_acl_async(
                    scope_id=scope_id,
                    primary_benefactor_id=primary_benefactor_id,
                    syn=syn,
                )
                for scope_id in scope_ids
            ],
            syn,
        ),
    )
    problems: list[str] = []
    for scope_id, scope_acl in zip(scope_ids, scope_acls):
        if scope_acl is not None:
            problems.extend(
                _find_acl_mismatch_problems(
                    folder_id=folder_id,
                    primary_acl=primary_acl,
                    scope_id=scope_id,
                    scope_acl=scope_acl,
                    everyone_ids=everyone_ids,
                )
            )

    if problems:
        syn.logger.warning(
            "Some folders in scope do not give access to the same principals as the "
            f"primary folder {folder_id}. The grid may not work for some users:\n"
            + "\n".join(problems)
        )


async def _get_primary_acl_async(
    folder_id: str, syn: Synapse
) -> tuple[str, dict[str, Any]] | None:
    """
    Gets the benefactor ID and the ACL of the primary folder.

    Arguments:
        folder_id: The ID of the primary folder.
        syn: A Synapse object that is logged in.

    Returns:
        The benefactor ID and the ACL of the benefactor, or None if the benefactor
        or the ACL cannot be read. For None, a debug message is logged.
    """
    try:
        benefactor = await get_entity_benefactor(folder_id, synapse_client=syn)
        benefactor_id = benefactor.id
        acl = await get_entity_acl(benefactor_id, synapse_client=syn)
    except SynapseError:
        syn.logger.debug(
            f"Could not read the ACL of the primary folder {folder_id}. The "
            "permissions check is skipped.",
            exc_info=True,
        )
        return None
    return benefactor_id, acl


async def _get_everyone_principal_ids_async(syn: Synapse) -> set[int]:
    """
    Gets the principal IDs of the public group and of all authenticated users.

    Arguments:
        syn: A Synapse object that is logged in.

    Returns:
        The principal IDs, as int. An ID that the realm does not give is left out.
        An empty set if the realm principals cannot be read. For an empty set
        because of an error, a debug message is logged.
    """
    try:
        realm_principals = await RealmPrincipals().get_async(synapse_client=syn)
    except SynapseError:
        syn.logger.debug(
            "Could not read the realm principals. The permissions check does not "
            "know which principals are the public and all authenticated users.",
            exc_info=True,
        )
        return set()
    return {
        int(principal_id)
        for principal_id in (
            realm_principals.public_group,
            realm_principals.authenticated_users,
        )
        if principal_id is not None
    }


async def _get_scope_acl_async(
    scope_id: str, primary_benefactor_id: str, syn: Synapse
) -> dict[str, Any] | None:
    """
    Gets the ACL of the benefactor of a scope folder, if that benefactor is not
    the benefactor of the primary folder.

    Arguments:
        scope_id: The ID of the scope folder.
        primary_benefactor_id: The ID of the benefactor of the primary folder.
        syn: A Synapse object that is logged in.

    Returns:
        The ACL of the benefactor of the scope folder. None if the scope folder has
        the same benefactor as the primary folder, or if the benefactor or the ACL
        cannot be read. For an ACL that cannot be read, a debug message is logged.
    """
    try:
        benefactor = await get_entity_benefactor(scope_id, synapse_client=syn)
        if benefactor.id == primary_benefactor_id:
            return None
        return await get_entity_acl(benefactor.id, synapse_client=syn)
    except SynapseError:
        syn.logger.debug(
            f"Could not read the ACL of the folder {scope_id}. The permissions "
            "check skips this folder.",
            exc_info=True,
        )
        return None


def _find_acl_mismatch_problems(
    folder_id: str,
    primary_acl: dict[str, Any],
    scope_id: str,
    scope_acl: dict[str, Any],
    everyone_ids: set[int],
) -> list[str]:
    """
    Finds the access problems between the primary folder and one scope folder.

    Two problems are found:
      - Cannot save rows: principals with UPDATE on the primary folder, but not on
        the scope folder.
      - Cannot open the grid: principals with UPDATE on the scope folder, but no
        READ on the primary folder. If a principal in everyone_ids has READ on the
        primary folder, no principal has this problem.

    Arguments:
        folder_id: The ID of the primary folder.
        primary_acl: The ACL of the benefactor of the primary folder.
        scope_id: The ID of the scope folder.
        scope_acl: The ACL of the benefactor of the scope folder.
        everyone_ids: The principal IDs of the public group and of all
            authenticated users.

    Returns:
        One message line for each problem. The list is empty if there is no
        problem.
    """
    update_on_primary = _principals_with_access(primary_acl, "UPDATE")
    read_on_primary = _principals_with_access(primary_acl, "READ")
    update_on_scope = _principals_with_access(scope_acl, "UPDATE")

    problems: list[str] = []

    # Principals that can edit the primary folder but not the scope folder. They
    # can work in the grid, but they cannot save rows for files in the scope
    # folder, because a save writes annotations to the file and needs UPDATE. If the
    # public or all authenticated users have UPDATE on the scope folder, all users
    # can save rows, and no principal has this problem.
    cannot_save = _principals_without_access(
        principals=update_on_primary,
        access_holders=update_on_scope,
        everyone_ids=everyone_ids,
    )
    if cannot_save:
        problems.append(
            f"  {scope_id}: principals {_join_principal_ids(cannot_save)} have "
            f"UPDATE on the primary folder {folder_id} but not on {scope_id}. They "
            f"cannot save rows for files in {scope_id}. To fix, give them UPDATE "
            f"on {scope_id}."
        )

    # Principals that can edit the scope folder but cannot read the primary folder.
    # The grid belongs to the primary folder, so they cannot open it. If the public
    # or all authenticated users have READ on the primary folder, all users can open
    # the grid, and no principal has this problem.
    cannot_open = _principals_without_access(
        principals=update_on_scope,
        access_holders=read_on_primary,
        everyone_ids=everyone_ids,
    )
    if cannot_open:
        problems.append(
            f"  {scope_id}: principals {_join_principal_ids(cannot_open)} have "
            f"UPDATE on {scope_id} but no READ on the primary folder {folder_id}. "
            f"They cannot open the grid. To fix, give them READ on {folder_id}."
        )

    return problems


def _principals_without_access(
    principals: set[int],
    access_holders: set[int],
    everyone_ids: set[int],
) -> set[int]:
    """
    Gets the principals that do not have an access.

    If a principal in everyone_ids is in access_holders, all users have the
    access, and the result is empty.

    Arguments:
        principals: The principal IDs to check.
        access_holders: The principal IDs that have the access.
        everyone_ids: The principal IDs of the public group and of all
            authenticated users.

    Returns:
        The principal IDs in principals that do not have the access.
    """
    if access_holders & everyone_ids:
        return set()
    return principals - access_holders


def _principals_with_access(acl: dict[str, Any], access_type: str) -> set[int]:
    """
    Gets the principal IDs that have an access type in an ACL.

    Arguments:
        acl: An AccessControlList in dict form, with the key resourceAccess.
        access_type: The access type to look for, for example READ or UPDATE.

    Returns:
        The principal IDs, as int, that have the access type.
    """
    return {
        int(resource_access["principalId"])
        for resource_access in acl.get("resourceAccess", [])
        if access_type in resource_access.get("accessType", [])
    }


def _join_principal_ids(principal_ids: set[int]) -> str:
    """
    Joins principal IDs into a sorted, comma-separated str.

    Arguments:
        principal_ids: The principal IDs.

    Returns:
        The sorted principal IDs, separated by a comma and a space.
    """
    return ", ".join(str(principal_id) for principal_id in sorted(principal_ids))


def _bind_schema_to_scope_folders(
    folder_id: str,
    scope_ids: list[str],
    scope_entities: dict[str, Any],
    schema_uri: str,
    enable_derived_annotations: bool,
    entity_view_id: str,
    syn: Synapse,
) -> None:
    """
    Binds the JSON Schema to each folder in scope_ids, in order. The binding stops
    at the first failure. There is no rollback.

    Arguments:
        folder_id: The ID of the primary folder. Its schema is already bound.
        scope_ids: The local list of scope IDs.
        scope_entities: The entities from _validate_scope, keyed by ID.
        schema_uri: The JSON Schema URI to bind.
        enable_derived_annotations: If true, enable derived annotations.
        entity_view_id: The ID of the EntityView that was created.
        syn: A Synapse object that is logged in.

    Raises:
        SynapseError: If the schema cannot be bound to a folder. The message names
            the primary folder, the scope folders that are bound, the scope folders
            that are not bound, and the EntityView. The original exception is
            chained.
    """
    bound: list[str] = []
    for index, scope_id in enumerate(scope_ids):
        syn.logger.info(f"Attempting to bind schema {schema_uri} to folder {scope_id}.")
        try:
            scope_entities[scope_id].bind_schema(
                json_schema_uri=schema_uri,
                enable_derived_annotations=enable_derived_annotations,
                synapse_client=syn,
            )
        except Exception as e:
            not_bound = scope_ids[index:]
            message = (
                f"Could not bind schema {schema_uri} to folder {scope_id}. The task "
                "was not created, and these changes stay in Synapse: the schema is "
                f"bound to the primary folder {folder_id}"
                + (
                    f" and to these folders in scope_ids: {', '.join(bound)}"
                    if bound
                    else ""
                )
                + f". The schema is not bound to: {', '.join(not_bound)}. The "
                f"EntityView {entity_view_id} was created."
            )
            syn.logger.exception(message)
            raise SynapseError(message) from e
        bound.append(scope_id)
        syn.logger.info(f"Successfully bound schema {schema_uri} to folder {scope_id}.")
