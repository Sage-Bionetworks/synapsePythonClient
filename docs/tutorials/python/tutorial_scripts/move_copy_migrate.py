"""
Here is where you'll find the code for the "Move, copy, or migrate files" guide.
"""

# --8<-- [start:setup]
import os

import synapseclient
from synapseclient.models import File, Folder, Project

syn = synapseclient.login()

# Project A: your own project, on the default Synapse storage
my_project = Project(name="My uniquely named project about Alzheimer's Disease").get()
experiment_1_folder = Folder(
    name="biospecimen_experiment_1", parent_id=my_project.id
).get()
experiment_2_folder = Folder(
    name="biospecimen_experiment_2", parent_id=my_project.id
).get()

# Project B: a second project that uses the same storage location as Project A
shared_project = Project(
    name="My uniquely named shared project about Alzheimer's Disease"
).get()

# Replace these with the Synapse IDs of your own files
MY_FILE_ID = "syn1234567"
MY_OTHER_FILE_ID = "syn7654321"
# --8<-- [end:setup]

# --8<-- [start:check_storage_locations]
# Where is the file's data stored today?
my_file = File(id=MY_FILE_ID, download_file=False).get()
file_storage_location_id = my_file.file_handle.storage_location_id

# Where does the destination store new uploads?
upload_destination = shared_project.get_upload_destination()
destination_storage_location_id = upload_destination["storageLocationId"]

print(f"File data is in storage location {file_storage_location_id}")
print(f"Destination uploads to storage location {destination_storage_location_id}")
if file_storage_location_id == destination_storage_location_id:
    print("Same storage location: no migration needed.")
else:
    print(
        "Different storage locations: a move or copy leaves the data where it is, "
        "and logs a warning. To store the data in the destination's storage "
        "location, migrate it, or download and re-upload it."
    )
# --8<-- [end:check_storage_locations]

# --8<-- [start:move_file]
# Scenario 1a: keep one copy, in another folder of the same project.
# force_version=False keeps the file's version: a move only changes the parent.
my_file = File(id=MY_FILE_ID, download_file=False, force_version=False).get()
my_file.parent_id = experiment_2_folder.id
my_file = my_file.store()
print(f"Moved {my_file.id} to {my_file.parent_id}")
# --8<-- [end:move_file]

# --8<-- [start:copy_file]
# Scenario 2b: keep two entities, one in each project
copied_file = File(id=MY_OTHER_FILE_ID).copy(parent_id=shared_project.id)
print(f"Copied {MY_OTHER_FILE_ID} to {copied_file.id} in {copied_file.parent_id}")

# Both entities point to the same stored data
original = File(id=MY_OTHER_FILE_ID, download_file=False).get()
print(
    "Same storage location:",
    original.file_handle.storage_location_id
    == copied_file.file_handle.storage_location_id,
)
# --8<-- [end:copy_file]

# --8<-- [start:migrate]
# Scenario 3a: keep one copy, in a project that uses a storage location you own.
# WARNING: This changes where the data of every file in the folder is stored.
# Read the Migration tutorial and run against a test folder first.

# Replace these with your storage location's ID, and the Synapse ID of the
# project that uses it
DEST_STORAGE_LOCATION_ID = 12345
DESTINATION_PROJECT_ID = "syn3456789"

# Migration keeps track of its progress in a local database file
MIGRATION_DB_PATH = os.path.expanduser("~/my_ad_project/migration.db")
os.makedirs(os.path.dirname(MIGRATION_DB_PATH), exist_ok=True)

# Step 1: make the folder upload to the destination storage location
experiment_1_folder.set_storage_location(storage_location_id=DEST_STORAGE_LOCATION_ID)

# Step 2: migrate the data of every version of every file in the folder.
# First, list what will be migrated.
index_result = experiment_1_folder.index_files_for_migration(
    dest_storage_location_id=DEST_STORAGE_LOCATION_ID,
    db_path=MIGRATION_DB_PATH,
    file_version_strategy="all",
)
print(f"Indexed counts by status: {index_result.counts_by_status}")

# Then migrate it. This asks you to confirm first. It returns None if you decline,
# or if it runs outside an interactive shell without force=True.
migrate_result = experiment_1_folder.migrate_indexed_files(
    db_path=index_result.db_path,  # the same file the index step wrote
)
if migrate_result is not None:
    print(f"Migrated counts by status: {migrate_result.counts_by_status}")

    # Step 3: the folder and its data now use the destination storage location,
    # so moving it into the destination project doesn't log a warning
    experiment_1_folder.parent_id = DESTINATION_PROJECT_ID
    experiment_1_folder = experiment_1_folder.store()
    print(f"Moved {experiment_1_folder.id} to {experiment_1_folder.parent_id}")
# --8<-- [end:migrate]

# --8<-- [start:download_and_reupload]
# Scenario 3b: keep two independent copies, one in each storage location.
# Replace this with the Synapse ID of a folder in a project that uses a
# different storage location.
OTHER_STORAGE_FOLDER_ID = "syn2345678"

download_directory = os.path.expanduser("~/my_ad_project/downloads")
os.makedirs(download_directory, exist_ok=True)

original = File(id=MY_OTHER_FILE_ID, path=download_directory).get()

independent_copy = File(
    path=original.path,
    parent_id=OTHER_STORAGE_FOLDER_ID,
    annotations=original.annotations,
    description=original.description,
).store()
print(
    f"Uploaded {independent_copy.id} to storage location "
    f"{independent_copy.file_handle.storage_location_id}"
)
# --8<-- [end:download_and_reupload]
