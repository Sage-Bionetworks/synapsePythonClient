# How to Set Up Metadata Curation Workflows

This guide is for **curation administrators** — the person responsible for designing a curation workflow: choosing a JSON schema, deciding whether metadata is record-based or file-based, creating the `CurationTask`, and reviewing the validation results contributors submit.

If you're a data contributor opening a task an administrator has already created, see [How to Enter and Update Metadata for a Curation Task](metadata_contribution.md) instead.

## What you'll accomplish

By following this guide, you will:

- Find and select the right JSON schema for your data type
- Create a record-based or file-based metadata curation workflow
- Configure curation tasks that guide contributors through metadata entry

## Prerequisites

- A Synapse account with project creation permissions
- Python environment with synapseclient and the `curator` extension installed (`pip install --upgrade "synapseclient[curator]"`)
- An existing Synapse project and folder where you want to manage metadata
- A JSON Schema registered in Synapse (many schemas are already available for Sage-affiliated projects, or you can register your own by following the [JSON Schema tutorial](../../../tutorials/python/json_schema.md))
  - If you are using the [Curator CSV data model](../../../explanations/curator_data_model.md), you can create JSON schemas by following this [guide](schema_operations.md)
- (Optional) An existing Synapse team if you want multiple users to collaborate on the same Grid session. Pass the team's ID as `assignee_principal_id` when creating the curation task.

## Step 1: Authenticate and import required functions

```python
from synapseclient.extensions.curator import (
    create_record_based_metadata_task,
    create_file_based_metadata_task,
    query_schema_registry
)
from synapseclient.models import (
    ViewTypeMask,
)
from synapseclient import Synapse
from synapseclient.models import Grid
from synapseclient.models.table_components import Query

syn = Synapse()
syn.login()
```

## Step 2: Find the right schema for your data

Before creating a curation task, identify which JSON schema matches your data type. Many schemas are already registered in Synapse for Sage-affiliated projects. The schema registry contains validated schemas organized by data coordination center (DCC) and data type.

**If you need to register your own schema**, follow the [JSON Schema tutorial](../../../tutorials/python/json_schema.md) to understand the registration process.

```python
# Find the latest schema for your specific data type
schema_uri = query_schema_registry(
    synapse_client=syn,
    dcc="ad",  # Your data coordination center, check out the `syn69735275` table if you do not know your code
    datatype="IndividualAnimalMetadataTemplate"  # Your specific data type
)

print("Latest schema URI:", schema_uri)
```

**When to use this approach:** You know your DCC and data type, you want the most current schema version, and it has already been registered into <https://www.synapse.org/Synapse:syn69735275/tables/>.

**Alternative - browse available schemas:**

```python
# Get all versions to see what's available
all_schemas = query_schema_registry(
    synapse_client=syn,
    dcc="ad",
    datatype="IndividualAnimalMetadataTemplate",
    return_latest_only=False
)
```

## Step 3: Choose your metadata workflow type

### Option A: Record-based metadata

Use this when metadata is normalized in structured records to eliminate duplication and ensure consistency.

```python
record_set, curation_task = create_record_based_metadata_task(
    synapse_client=syn,
    folder_id="syn987654321",          # Folder where RecordSet Entity will be stored
    record_set_name="AnimalMetadata_Records",
    record_set_description="Centralized metadata for animal study data",
    curation_task_name="AnimalMetadata_Curation", # Must be unique within the project
    upsert_keys=["StudyKey"],          # Fields that uniquely identify records
    instructions="Complete all required fields according to the schema. Use StudyKey to link records to your data files.",
    schema_uri=schema_uri,             # Schema found in Step 2
    bind_schema_to_record_set=True,
    create_grid=False,
    assignee_principal_id=123456     # Optional: Assign to a user or team
)

print(f"Created RecordSet: {record_set.id}")
print(f"Created CurationTask: {curation_task.task_id}")
```

**What this creates:**

- A RecordSet where metadata is stored as structured records (like a spreadsheet)
- A CurationTask that guides users through completing the metadata
- Automatic schema binding for validation

### Option B: File-based metadata (for unique per-file metadata)

Use this when metadata describes individual data files and is stored as annotations directly on each file.

```python
entity_view, task = create_file_based_metadata_task(
    synapse_client=syn,
    folder_id="syn987654321",          # Folder containing your data files
    curation_task_name="FileMetadata_Curation", # Must be unique within the project
    instructions="Annotate each file with metadata according to the schema requirements.",
    attach_wiki=False,                 # Shows the entity view on the folder's wiki page, creating the wiki if needed (Defaults to False)
    entity_view_name="Animal Study Files View",
    schema_uri=schema_uri,             # Schema found in Step 2
    assignee_principal_id=123456,    # Optional: Assign to a user or team
    view_type_mask=ViewTypeMask.FILE,  # Optional: include additional entity types in the view (ViewTypeMask.FILE | ViewTypeMask.DOCKER). (Defaults to ViewTypeMask.FILE)
    return_entities=True               # Return EntityView and CurationTask objects (becomes the default in v5.0.0)
)

print(f"Created EntityView: {entity_view.id}")
print(f"Created CurationTask: {task.task_id}")

```

**What this creates:**

- An EntityView that displays all files in the folder (and in each folder in `scope_ids`, refer to [Covering files in several folders](#covering-files-in-several-folders))
- A CurationTask for guided metadata entry
- Automatic schema binding to the folder for validation
- Optional wiki attached to the folder

### Covering files in several folders

If the files for one task are in more than one folder, give the other folders in `scope_ids`. The EntityView shows the files of the primary folder (`folder_id`) and of each folder in `scope_ids`.

```python
entity_view, task = create_file_based_metadata_task(
    synapse_client=syn,
    folder_id="syn987654321",                     # Primary folder
    scope_ids=["syn987654322", "syn987654323"],   # More folders in the view scope
    curation_task_name="FileMetadata_Curation",
    instructions="Annotate each file with metadata according to the schema requirements.",
    schema_uri=schema_uri,                        # Bound to the primary folder and to each folder in scope_ids
    return_entities=True,
)
```

The rules:

- Each entry in `scope_ids` must be a Folder. A Project or a File raises a `ValueError`. `folder_id` can still be a Folder or a Project.
- A folder in the scope must not be inside another folder in the scope (`folder_id` or `scope_ids`). A nested folder raises a `ValueError`. If `folder_id` is a Project, a folder in that Project cannot be in `scope_ids`, because the Project scope already includes it.
- `scope_ids` must be a list or a tuple. A single `str` raises a `TypeError`. Duplicate entries and `folder_id` are removed, with a warning.
- If you give `schema_uri`, the schema is bound to each folder in `scope_ids`. You must have UPDATE permission on each of these folders, or a `SynapseAuthorizationError` is raised. If a folder in `scope_ids` has a different schema bound directly to it, the new schema replaces it and a warning lists each of these folders. A schema that a folder inherits from a parent is not replaced.
- If you omit `schema_uri`, each folder in `scope_ids` must have the same effective JSON Schema version (bound or inherited) as the primary folder. A folder with a different version, or with no schema, raises a `ValueError`.
- The EntityView and the wiki are in the primary folder. The columns come from the schema of the primary folder.
- The CurationTask shows only in the project of the primary folder.
- All uploads from the grid go to the primary folder.

All validation occurs before a change is made in Synapse. If a later step fails, there is no rollback: schema bindings, the EntityView, and the CurationTask can stay in Synapse. If the schema cannot be bound to a folder in `scope_ids`, the error message names the folders that are bound, the folders that are not bound, and the EntityView that was created, so that you can remove them. For a failure in a different step, the error message does not give this list.

!!! warning "Permissions on the folders"
    A user who edits the grid needs READ on the primary folder and UPDATE on each folder in the scope. If a folder in `scope_ids` does not give the same access as the primary folder, a warning is logged. It lists the principals that cannot save rows, and the principals that cannot open the grid. The task is created anyway.

### Controlling the order of the columns

Both [create_record_based_metadata_task][synapseclient.extensions.curator.create_record_based_metadata_task] and [create_file_based_metadata_task][synapseclient.extensions.curator.create_file_based_metadata_task] accept an optional `column_order` that controls the left-to-right order of the columns contributors see in the grid. JSON Schema property order is not reliably preserved by downstream applications, so pass the order explicitly here instead of relying on the schema.

You only need to name the columns that need intentional placement. Every column you leave out stays visible and is appended after the ones you named, in its existing relative order. This keeps the configuration short as properties are added to the schema over time.

A few columns are always pinned to the front and cannot be moved:

- Record-based tasks pin the `upsert_keys`, because they identify each row.
- File-based tasks pin `name` and `id`.

Naming a pinned column in `column_order` has no effect — it stays in its pinned position and is not duplicated. A name that does not match any available column raises a `ValueError`.

```python
record_set, curation_task = create_record_based_metadata_task(
    synapse_client=syn,
    folder_id="syn987654321",
    record_set_name="AnimalMetadata_Records",
    record_set_description="Centralized metadata for animal study data",
    curation_task_name="AnimalMetadata_Curation",
    upsert_keys=["StudyKey"],
    column_order=["diagnosis", "specimenType", "assay"],
    instructions="Complete all required fields according to the schema.",
    schema_uri=schema_uri,
    create_grid=False,
)

# Resulting column order:
# StudyKey, diagnosis, specimenType, assay, <remaining schema properties>
```

```python
entity_view, task = create_file_based_metadata_task(
    synapse_client=syn,
    folder_id="syn987654321",
    curation_task_name="FileMetadata_Curation",
    instructions="Annotate each file with metadata according to the schema requirements.",
    entity_view_name="Animal Study Files View",
    schema_uri=schema_uri,
    column_order=["patientId", "sampleId", "assay", "fileFormat"],
    return_entities=True,
)

# Resulting column order:
# name, id, patientId, sampleId, assay, fileFormat, <remaining columns>
```

For file-based tasks the available columns include the Synapse managed columns such as `createdBy` and `modifiedOn` in addition to the JSON Schema properties, so you may place those wherever you like. They are no longer pinned to the front — only `name` and `id` are — which lets contributor-relevant metadata appear before system metadata.

### Controlling who can access the grid session

Both [create_record_based_metadata_task][synapseclient.extensions.curator.create_record_based_metadata_task] and [create_file_based_metadata_task][synapseclient.extensions.curator.create_file_based_metadata_task] accept an optional `authorization_mode` that tells clients how to scope access when a grid session is created for the task:

- `SESSION_OWNER` (the server default applied when the mode is omitted) limits access to the session owner and their team. Use it when curation should be restricted to a specific user or team.
- `SOURCE_BENEFACTOR` extends access to anyone with `EDIT` rights on the source entity. Use it when curation should be open to all editors of the source.

```python

entity_view_id, task_id = create_file_based_metadata_task(
    synapse_client=syn,
    folder_id="syn987654321",
    curation_task_name="FileMetadata_Curation",
    instructions="Annotate each file with metadata according to the schema requirements.",
    entity_view_name="Animal Study Files View",
    schema_uri=schema_uri,
    authorization_mode="SOURCE_BENEFACTOR",
)
```

When [CurationTask.create_grid_session][synapseclient.models.CurationTask.create_grid_session] is later called, it forwards this mode to the new grid session and the server uses it to determine access: `SESSION_OWNER` limits access to the session owner (the caller, or an explicit `owner_principal_id`) and their team, while `SOURCE_BENEFACTOR` lets the session inherit access from the source entity's benefactor.

!!! warning "Changing the mode invalidates the active session"
    Updating `authorization_mode` on an existing task causes the server to automatically clear `activeSessionId` on the task status. The previously active grid session is no longer linked to the task, so you must create a new grid session before curation can continue.

## Complete example script

Here's the full script that demonstrates both workflow types:

```python
from pprint import pprint
from synapseclient.extensions.curator import (
    create_record_based_metadata_task,
    create_file_based_metadata_task,
    query_schema_registry
)
from synapseclient import Synapse

# Step 1: Authenticate
syn = Synapse()
syn.login()

# Step 2: Find schema
schema_uri = query_schema_registry(
    synapse_client=syn,
    dcc="ad",
    datatype="IndividualAnimalMetadataTemplate"
)
print("Using schema:", schema_uri)

# Step 3A: Create record-based workflow
record_set, curation_task = create_record_based_metadata_task(
    synapse_client=syn,
    folder_id="syn987654321",
    record_set_name="AnimalMetadata_Records",
    record_set_description="Centralized animal study metadata",
    curation_task_name="AnimalMetadata_Curation",
    upsert_keys=["StudyKey"],
    instructions="Complete metadata for all study animals using StudyKey to link records to data files.",
    schema_uri=schema_uri,
    bind_schema_to_record_set=True,
    create_grid=False,
    assignee_principal_id=123456  # Optional: Assign to a user or team
)

print("Record-based workflow created:")
print(f"  RecordSet: {record_set.id}")
print(f"  CurationTask: {curation_task.task_id}")

# Step 3B: Create file-based workflow
entity_view, task = create_file_based_metadata_task(
    synapse_client=syn,
    folder_id="syn987654321",
    curation_task_name="FileMetadata_Curation",
    instructions="Annotate each file with complete metadata according to schema.",
    attach_wiki=True,
    entity_view_name="Animal Study Files View",
    schema_uri=schema_uri,
    assignee_principal_id=123456,  # Optional: Assign to a user or team
    view_type_mask=ViewTypeMask.FILE,  # Optional: include additional entity types in the view (ViewTypeMask.FILE | ViewTypeMask.DOCKER). (Defaults to ViewTypeMask.FILE)
    return_entities=True               # Return EntityView and CurationTask objects (becomes the default in v5.0.0)
)

print("File-based workflow created:")
print(f"  EntityView: {entity_view.id}")
print(f"  CurationTask: {task.task_id}")
```

## Step 4: Work with metadata and validate (Record-based workflow)

After creating a record-based metadata task, collaborators can enter metadata through the Grid interface. Once metadata entry is complete, you'll want to validate the data against your schema and identify any issues.

### The metadata curation workflow

1. **Data Entry**: Collaborators use the Grid interface (via the curation task link in the Synapse web UI) to enter metadata
2. **Grid Export**: Export the Grid session back to the RecordSet to save changes (this can be done via the web UI or programmatically)
3. **Validation**: Retrieve detailed validation results to identify schema violations
4. **Correction**: Fix any validation errors and repeat as needed

### Creating and exporting a Grid session

Validation results are only generated when a Grid session is exported back to the RecordSet. This triggers Synapse to validate each row against the bound schema. You have two options:

**Option A: Via the Synapse web UI (most common)**

Users can access the curation task through the Synapse web interface, enter/edit data in the Grid, and click the export button. This automatically generates validation results.

**Option B: Programmatically create and export a Grid session**

```python
from synapseclient import Synapse
from synapseclient.models import RecordSet
from synapseclient.models.curation import Grid

syn = Synapse()
syn.login()

# Get your RecordSet (must have a schema bound)
record_set = RecordSet(id="syn987654321").get()

# Create a Grid session from the RecordSet
grid = Grid(record_set_id=record_set.id).create()

# At this point, users can interact with the Grid (either programmatically or via web UI)
# When ready to save changes and generate validation results, export back to RecordSet
grid.export_to_record_set()

# Clean up the Grid session
grid.delete()

# Re-fetch the RecordSet to get the updated validation_file_handle_id
record_set = RecordSet(id=record_set.id).get()
```

**Important**: The `validation_file_handle_id` attribute is only populated after a Grid export operation. Until then, `get_detailed_validation_results()` will return `None`.

### Getting detailed validation results

After exporting from a Grid session with a bound schema, Synapse automatically validates each row against the schema and generates a detailed validation report. Here's how to retrieve and analyze those results:

```python
from synapseclient import Synapse
from synapseclient.models import RecordSet

syn = Synapse()
syn.login()

# After Grid export (either via web UI or programmatically)
# retrieve the updated RecordSet
record_set = RecordSet(id="syn987654321").get()

# Get detailed validation results as a pandas DataFrame
validation_results = record_set.get_detailed_validation_results()

if validation_results is not None:
    print(f"Total rows validated: {len(validation_results)}")

    # Filter for valid and invalid rows
    valid_rows = validation_results[validation_results['is_valid'] == True]
    invalid_rows = validation_results[validation_results['is_valid'] == False]

    print(f"Valid rows: {len(valid_rows)}")
    print(f"Invalid rows: {len(invalid_rows)}")

    # Display details of any validation errors
    if len(invalid_rows) > 0:
        print("\nRows with validation errors:")
        for idx, row in invalid_rows.iterrows():
            print(f"\nRow {row['row_index']}:")
            print(f"  Error: {row['validation_error_message']}")
            print(f"  ValidationError: {row['all_validation_messages']}")
else:
    print("No validation results available. The Grid session must be exported to generate validation results.")
```

### Example: Complete validation workflow for animal study metadata

This example demonstrates the full workflow from creating a curation task through validating the submitted metadata:

```python
from synapseclient import Synapse
from synapseclient.extensions.curator import create_record_based_metadata_task, query_schema_registry
from synapseclient.models import RecordSet
from synapseclient.models.curation import Grid
import pandas as pd
import tempfile
import os
import time

syn = Synapse()
syn.login()

# Step 1: Find the schema
schema_uri = query_schema_registry(
    synapse_client=syn,
    dcc="ad",
    datatype="IndividualAnimalMetadataTemplate"
)

# Step 1.5: Create initial test data with validation examples
# Row 1: VALID - all required fields present and valid
# Row 2: INVALID - missing required field 'genotype'
# Row 3: INVALID - invalid enum value for 'sex' ("other" not in enum)
test_data = pd.DataFrame({
    "individualID": ["ANIMAL001", "ANIMAL002", "ANIMAL003"],
    "species": ["Mouse", "Mouse", "Mouse"],
    "sex": ["female", "male", "other"],  # Row 3: invalid enum
    "genotype": ["5XFAD", None, "APOE4KI"],  # Row 2: missing required field
    "genotypeBackground": ["C57BL/6J", "C57BL/6J", "C57BL/6J"],
    "modelSystemName": ["5XFAD", "5XFAD", "APOE4KI"],
    "dateBirth": ["2024-01-15", "2024-02-20", "2024-03-10"],
    "individualIdSource": ["JAX", "JAX", "JAX"],
})

# Create a temporary CSV file with the test data
temp_fd, temp_csv = tempfile.mkstemp(suffix=".csv")
os.close(temp_fd)
test_data.to_csv(temp_csv, index=False)

# Step 2: Create the curation task (this creates an empty template RecordSet)
record_set, curation_task = create_record_based_metadata_task(
    synapse_client=syn,
    folder_id="syn987654321",
    record_set_name="AnimalMetadata_Records",
    record_set_description="Animal study metadata with validation",
    curation_task_name="AnimalMetadata_Validation_Example",
    upsert_keys=["individualID"],
    instructions="Enter metadata for each animal. All required fields must be completed.",
    schema_uri=schema_uri,
    bind_schema_to_record_set=True,
    create_grid=False,
)

time.sleep(10)

print(f"Curation task created with ID: {curation_task.task_id}")
print(f"RecordSet created with ID: {record_set.id}")

# Step 2.5: Upload the test data to the RecordSet
record_set = RecordSet(id=record_set.id).get(synapse_client=syn)
print("\nUploading test data to RecordSet...")
record_set.path = temp_csv
record_set = record_set.store(synapse_client=syn)
print(f"Test data uploaded to RecordSet {record_set.id}")

# Step 3: Collaborators enter data via the web UI, OR you can create/export a Grid programmatically
# For demonstration, here's the programmatic approach:
print("\nCreating Grid session for data entry...")
grid = Grid(record_set_id=record_set.id).create()
print("Grid session created. Users can now enter data.")

# After data entry is complete (either via web UI or programmatically),
# export the Grid to generate validation results
print("\nExporting Grid to RecordSet to generate validation results...")
grid.export_to_record_set()

# Clean up the Grid session
grid.delete()
print("Grid session exported and deleted.")

# Step 4: Refresh the RecordSet to get the latest validation results
print("\nRefreshing RecordSet to retrieve validation results...")
record_set = RecordSet(id=record_set.id).get()

# Step 5: Analyze validation results
validation_df = record_set.get_detailed_validation_results()

if validation_df is not None:
    # Summary statistics
    total_rows = len(validation_df)
    valid_count = (validation_df['is_valid'] == True).sum()  # noqa: E712
    invalid_count = (validation_df['is_valid'] == False).sum()  # noqa: E712

    print("\n=== Validation Summary ===")
    print(f"Total records: {total_rows}")
    print(f"Valid records: {valid_count} ({valid_count}/{total_rows})")
    print(f"Invalid records: {invalid_count} ({invalid_count}/{total_rows})")

    # Group errors by type for better understanding
    if invalid_count > 0:
        invalid_rows = validation_df[validation_df['is_valid'] == False]  # noqa: E712

        # Export detailed error report for review
        error_report = invalid_rows[['row_index', 'validation_error_message', 'all_validation_messages']]
        error_report_path = "validation_errors_report.csv"
        error_report.to_csv(error_report_path, index=False)
        print(f"\nDetailed error report saved to: {error_report_path}")

        # Show first few errors as examples
        print("\n=== Sample Validation Errors ===")
        for idx, row in error_report.head(3).iterrows():
            print(f"\nRow {row['row_index']}:")
            print(f"  Error: {row['validation_error_message']}")
            print(f"  ValidationError: {row['all_validation_messages']}")

# Clean up temporary file
if os.path.exists(temp_csv):
    os.unlink(temp_csv)

# Clean up RecordSet and CurationTask
curation_task.delete(delete_source=True)
```

In this example you would expect to get results like:

```
=== Sample Validation Errors ===

Row 0:
  Error: expected type: String, found: Long
  ValidationError: ["#/dateBirth: expected type: String, found: Long"]

Row 1:
  Error: 2 schema violations found
  ValidationError: ["#/genotype: expected type: String, found: Null","#/dateBirth: expected type: String, found: Long"]

Row 2:
  Error: 2 schema violations found
  ValidationError: ["#/dateBirth: expected type: String, found: Long","#/sex: other is not a valid enum value"]
```

**Key points about validation results:**

- **Automatic generation**: Validation results are created automatically when you export data from a Grid session with a bound schema
- **Row-level detail**: Each row in your RecordSet gets its own validation status and error messages
- **Multiple violations**: The `all_validation_messages` column contains all schema violations for a row, not just the first one
- **Iterative correction**: Use the validation results to identify issues, make corrections in the Grid, export again, and re-validate

### When validation results are available

Validation results are only available after:
1. A JSON schema has been bound to the RecordSet (set `bind_schema_to_record_set=True` when creating the task)
2. Data has been entered through a Grid session
3. **The Grid session has been exported back to the RecordSet** - This is the critical step that triggers validation and populates the `validation_file_handle_id` attribute

The export can happen in two ways:
- **Via the Synapse web UI**: Users click the export/save button in the Grid interface
- **Programmatically**: Call `grid.export_to_record_set()` after creating a Grid session

If `get_detailed_validation_results()` returns `None`, the most common reason is that the Grid session hasn't been exported yet. Check that `record_set.validation_file_handle_id` is not `None` after exporting.

## Additional utilities

### Validate schema binding on folders

Use this script to verify the schema on a folder against the items contained within that folder:

```python
from synapseclient import Synapse
from synapseclient.models import Folder

# The Synapse ID of the entity you want to bind the JSON Schema to. This should be the ID of a Folder where you want to enforce the schema.
FOLDER_ID = ""

syn = Synapse()
syn.login()

folder = Folder(id=FOLDER_ID).get()
schema_validation = folder.validate_schema()

print(f"Schema validation result for folder {FOLDER_ID}: {schema_validation}")
```

### List existing curation tasks

Use this script to see all curation tasks in a project:

```python
from pprint import pprint
from synapseclient import Synapse
from synapseclient.models.curation import CurationTask

PROJECT_ID = ""  # The Synapse ID of the project to list tasks from

syn = Synapse()
syn.login()

for curation_task in CurationTask.list(
    project_id=PROJECT_ID
):
    pprint(curation_task)
```

### Update the state of a curation task

Use this script to change a task's lifecycle state. Valid states are
NOT_STARTED, IN_PROGRESS, COMPLETED, and CANCELED.

```python
from synapseclient import Synapse
from synapseclient.models import CurationTask

TASK_ID = 123456  # The numeric ID of the CurationTask to update

syn = Synapse()
syn.login()

status = CurationTask(task_id=TASK_ID).set_task_state(
    state="COMPLETED",
    synapse_client=syn,
)

print(f"Task {TASK_ID} state is now: {status.state}")
```

## References

### API Documentation

- [query_schema_registry][synapseclient.extensions.curator.query_schema_registry] - Search for schemas in the registry
- [create_record_based_metadata_task][synapseclient.extensions.curator.create_record_based_metadata_task] - Create RecordSet-based curation workflows
- [create_file_based_metadata_task][synapseclient.extensions.curator.create_file_based_metadata_task] - Create EntityView-based curation workflows
- [RecordSet.get_detailed_validation_results][synapseclient.models.RecordSet.get_detailed_validation_results] - Get detailed validation results for RecordSet data
- [Grid.create][synapseclient.models.curation.Grid.create] - Create a Grid session from a RecordSet or EntityView
- [Grid.export_to_record_set][synapseclient.models.curation.Grid.export_to_record_set] - Export Grid data back to RecordSet and generate validation results
- [Folder.bind_schema][synapseclient.models.Folder.bind_schema] - Bind schemas to folders
- [Folder.validate_schema][synapseclient.models.Folder.validate_schema] - Validate folder schema compliance
- [CurationTask.list][synapseclient.models.CurationTask.list] - List curation tasks in a project
- [CurationTask.set_task_state][synapseclient.models.CurationTask.set_task_state] - Update the lifecycle state of a curation task

### Related Documentation

- [How to Enter and Update Metadata for a Curation Task](metadata_contribution.md) - The contributor-facing companion to this guide
- [JSON Schema Tutorial](../../../tutorials/python/json_schema.md) - Learn how to register schemas
- [Schema Registry](https://synapse.org/Synapse:syn69735275/tables/) - Browse available schemas
