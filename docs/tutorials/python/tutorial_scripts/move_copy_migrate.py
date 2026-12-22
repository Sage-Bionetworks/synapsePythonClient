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

# Where does the destination store new uploads? New uploads go to the first
# storage location in the project's upload setting. A project without one uses
# the default Synapse storage, storage location 1.
upload_setting = shared_project.get_project_setting()
destination_storage_location_id = upload_setting.locations[0] if upload_setting else 1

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

# --8<-- [start:migrate_set_storage_location]
# Scenario 3a: keep one copy, in a project that uses a storage location you own.
# WARNING: This changes where the data of every file in the folder is stored.
# Read the Migration tutorial and run against a test folder first.

# Replace these with your storage location's ID, and the Synapse ID of the
# project that uses it
DEST_STORAGE_LOCATION_ID = 12345
DESTINATION_PROJECT_ID = "syn3456789"

# Step 1: make the folder upload to the destination storage location
experiment_1_folder.set_storage_location(storage_location_id=DEST_STORAGE_LOCATION_ID)
print(f"Folder to migrate: {experiment_1_folder.id}")
# --8<-- [end:migrate_set_storage_location]

# Step 2: migrate the data with the `synapse migrate` command, in a terminal.
# See move_copy_migrate.sh.

# --8<-- [start:migrate_move_folder]
# Step 3: run this only after `synapse migrate` reports that the migration is
# complete. The folder and its data now use the destination storage location,
# so moving it into the destination project doesn't log a warning.
experiment_1_folder.parent_id = DESTINATION_PROJECT_ID
experiment_1_folder = experiment_1_folder.store()
print(f"Moved {experiment_1_folder.id} to {experiment_1_folder.parent_id}")
# --8<-- [end:migrate_move_folder]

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
