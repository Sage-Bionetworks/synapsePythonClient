[](){ #move-copy-migrate }
# Move, copy, or migrate files

Synapse has three ways to put an existing file somewhere new: **move**, **copy**,
and **migrate**. They look alike on the Synapse website, but they do different
things to the stored data. If you pick the wrong one, your data can stay in a
storage location you didn't intend, and depend on someone else's project or bucket.

This guide shows you how to pick the right one for three common scenarios, and how
to run it.

## Prerequisites

* Make sure that you have completed the [Installation](../tutorials/installation.md) and
  [Authentication](../tutorials/authentication.md) setup.
* The examples use the project, folders, and files from the
  [Project](../tutorials/python/project.md), [Folder](../tutorials/python/folder.md), and
  [File](../tutorials/python/file.md) tutorials.
* For Scenario 3, read the [Storage Location](../tutorials/python/storage_location.md)
  tutorial first.

## What each operation does

A file in Synapse is an **entity**, with a Synapse ID, a parent, and annotations,
that points to its data in a **storage location**. Each operation changes a different
part. See [Storage Location Architecture](../explanations/storage_location_architecture.md)
for how storage locations work.

| Operation              | Entity                                   | Where the data is stored                                   | Copies of the data             |
|------------------------|------------------------------------------|------------------------------------------------------------|--------------------------------|
| Move                   | Same entity and Synapse ID, new parent   | Unchanged                                                  | One                            |
| Copy                   | New entity with a new Synapse ID         | Unchanged: the new entity points to the same stored data   | One, shared by both entities   |
| Migrate                | Same entity and Synapse ID               | Changes to the destination storage location               | One                            |
| Download and re-upload | New entity with a new Synapse ID         | The destination's storage location                         | Two independent copies         |

!!! warning "Moving or copying never moves the data"
    A folder's or project's storage location decides where **new uploads** go.
    Moving or copying a file into that folder doesn't change where the file's
    existing data is stored. A copy still depends on the original storage
    location: if the data is removed from it, for example by the owner of an S3
    bucket, the copy stops working too.

    So the client logs a warning when you move or copy something into a place that
    uses a different storage location. The move or copy still
    goes through, and the data stays where it was. The client checks only the item
    you move or copy, not the files and subfolders inside a folder, so a folder
    whose contents use another storage location doesn't trigger the warning.

    To change where data is stored, [migrate it](#3a-keep-one-copy-migrate), or
    [download and re-upload it](#3b-keep-two-copies-download-and-re-upload).

## Choose an approach

| Where the file is going                               | Keep one copy | Keep two copies                              |
|-------------------------------------------------------|---------------|----------------------------------------------|
| Another folder in the same project                    | Move          | Copy, but avoid duplicates in one project    |
| Another project with the same storage location        | Move          | Copy                                         |
| A folder or project with a different storage location | Migrate       | Download and re-upload                       |

```mermaid
flowchart TD
    start{"Does the destination use the same<br>storage location as the file's data?"}
    start -->|Yes| same{"Keep the original too?"}
    same -->|No| move["Move"]
    same -->|Yes| copy["Copy"]
    start -->|No| other{"Keep the original too?"}
    other -->|No| migrate["Migrate"]
    other -->|Yes| reupload["Download and re-upload"]
```

### Permissions you need

| Operation              | On the file or folder you start from                                                            | On the destination                                            |
|------------------------|--------------------------------------------------------------------------------------------------|---------------------------------------------------------------|
| Move                   | `UPDATE` and `CHANGE_PERMISSIONS` on the item you move (the **Administrator** sharing level)   | `CREATE` (**Can edit** or higher)                             |
| Copy                   | `DOWNLOAD` (**Can download** or higher)                                                          | `CREATE` (**Can edit** or higher)                             |
| Migrate                | `UPDATE` and `DOWNLOAD` on the files (**Can edit** or higher)                                    | You must be the creator of the destination storage location   |
| Download and re-upload | `DOWNLOAD` (**Can download** or higher)                                                          | `CREATE` (**Can edit** or higher)                             |

Also:

- A file or folder usually inherits its sharing settings from its parent. So to move
  it, you usually need the **Administrator** level on the folder or project it's in
  now. See [Access Control](../explanations/access_control.md).
- You can't move a file or folder to a place that has fewer access restrictions
  than it has now.
- A copy skips, with a warning, any file that has access restrictions or that you
  can't download.

## 1. Set up and get your project, folders, and files

```python
--8<-- "docs/tutorials/python/tutorial_scripts/move_copy_migrate.py:setup"
```

## 2. Check where the data is stored

The client warns you when the storage locations differ. To check before you decide,
compare the storage location of the file's data with the storage location that the
destination uploads to.

```python
--8<-- "docs/tutorials/python/tutorial_scripts/move_copy_migrate.py:check_storage_locations"
```

<details class="example">
  <summary>You'll notice the output looks like:</summary>

```
File data is in storage location 1
Destination uploads to storage location 1
Same storage location: no migration needed.
```
</details>

Storage location `1` is the default Synapse storage.

## Scenario 1: Inside one project

In this scenario both folders use the project's storage location, so after a move or
copy, the data is already in the right storage location.

### 1a. Keep one copy: move

Set the file's `parent_id` and store it. The file keeps its Synapse ID, annotations,
and versions. Only its parent changes.

```python
--8<-- "docs/tutorials/python/tutorial_scripts/move_copy_migrate.py:move_file"
```

From the command line, use [`synapse mv`](../tutorials/command_line_client.md#mv).

### 1b. Keep two copies: copy

`File.copy()` creates a new entity in the destination folder. Both entities point to
the same stored data. See the example in [2b](#2b-keep-two-copies-copy).

Both approaches work, but avoid keeping duplicates in one project. If the project has
a storage limit, the copy counts toward it, even though the data isn't stored twice.

## Scenario 2: Between two projects on the same storage location

### 2a. Keep one copy: move

This works the same way as [1a](#1a-keep-one-copy-move), with a folder or project in
the other project as the new parent. You don't need any project-level permissions
beyond the ones in the [table above](#permissions-you-need).

### 2b. Keep two copies: copy

```python
--8<-- "docs/tutorials/python/tutorial_scripts/move_copy_migrate.py:copy_file"
```

<details class="example">
  <summary>You'll notice the output looks like:</summary>

```
Copied syn7654321 to syn8765432 in syn5678901
Same storage location: True
```
</details>

The copy is a new entity that you created, pointing to the same stored data as the
original. The copy keeps working if someone deletes the original entity: Synapse
removes stored data only when no file in Synapse points to it anymore.

Both approaches work. When different people own the two projects, prefer copy: each
owner keeps their own entity, and you don't need the Administrator level on the
original. If the projects have storage limits, the file counts toward both of them.

To copy a whole folder or project, use `Folder.copy()` or `Project.copy()`. From the
command line, use [`synapse cp`](../tutorials/command_line_client.md#cp).

## Scenario 3: To a different storage location

In this scenario your project uses the default Synapse storage, and the destination
project uses a different storage location, such as an S3 bucket that a program or
organization owns.

- **A move leaves the data behind.** The file appears in the destination project, but
  its data stays in your project's storage location. The client logs a warning.
- **So does a copy.** The new entity in the destination only points to the data in
  your project's storage location. The client logs a warning.

A move or copy is fine if you only want the file to appear in the destination
project, and you accept that its data stays in, and depends on, your project's
storage. To get the data into the destination's storage location, use one of these
instead.

### 3a. Keep one copy: migrate

Migration copies the data into the destination storage location and updates the same
entities to point to it. Synapse IDs, annotations, and folder structure don't change.

- You must be the creator of the destination storage location. For an S3 bucket, your
  Synapse username must be in the bucket's `owner.txt` file when you create the
  storage location. See the [Storage Location](../tutorials/python/storage_location.md) tutorial.
- Migration works only between S3 storage locations in the same AWS region.
- If someone else owns the destination storage location, ask them to run the
  migration.

Migration doesn't change where the entities are, so it takes three steps.

**Step 1: make the folder upload to the destination storage location.**

```python
--8<-- "docs/tutorials/python/tutorial_scripts/move_copy_migrate.py:migrate_set_storage_location"
```

**Step 2: migrate the data** with the [`synapse migrate`](../tutorials/command_line_client.md#migrate)
command, in a terminal. Set the folder's Synapse ID, printed in Step 1, your storage
location's ID, and the path to a local file where migration keeps track of its
progress:

```bash
--8<-- "docs/tutorials/python/tutorial_scripts/move_copy_migrate.sh:migrate_setup"
```

By default, migration adds a new version in the destination storage location and
leaves older versions where they are. To keep only one copy of the data, use
`--file_version_strategy all` to migrate every version.

First, do a dry run. It lists what will be migrated, without migrating anything, and
writes the list to a CSV file that you can review:

```bash
--8<-- "docs/tutorials/python/tutorial_scripts/move_copy_migrate.sh:migrate_dry_run"
```

Then run the same command without `--dryRun`. It asks you to confirm before it
migrates anything:

```bash
--8<-- "docs/tutorials/python/tutorial_scripts/move_copy_migrate.sh:migrate_data"
```

<details class="example">
  <summary>You'll notice the output looks like:</summary>

```
Indexed 3 items, 3 needing migration, 0 already stored in destination storage location (12345). Encountered 0 errors.
...
Completed migration of syn4567890. 3 files migrated. 0 errors encountered
```
</details>

**Step 3: move the folder into the destination project.** Do this only after the
migration is complete. The folder and its data now use the destination's storage
location, so the move doesn't log a warning.

```python
--8<-- "docs/tutorials/python/tutorial_scripts/move_copy_migrate.py:migrate_move_folder"
```

!!! warning
    Migration changes existing entities. Run it on a test folder first, and review
    the dry run's CSV file before you migrate. The [Migration](../tutorials/python/migration.md)
    tutorial explains each step and its options.

### 3b. Keep two copies: download and re-upload

Download the file, then upload it to a folder in the destination project. The upload
goes to the destination's storage location, so you get two independent copies. The
new copy keeps working if the original is deleted.

```python
--8<-- "docs/tutorials/python/tutorial_scripts/move_copy_migrate.py:download_and_reupload"
```

- The new file has a new Synapse ID. The example copies the annotations and
  description. Add [provenance](../tutorials/python/activity.md) if you want to link the new
  file to the original.
- Downloading data out of AWS can cost the owner of the source storage location
  data transfer (egress) fees. To avoid this, run the download and upload on a
  machine in the same AWS region as the source. The default Synapse storage is in
  `us-east-1`.
- For many files, see [Download data in bulk](../tutorials/python/download_data_in_bulk.md) and
  [Upload data in bulk](../tutorials/python/upload_data_in_bulk.md).

## Source code for these examples

<details class="quote">
  <summary>Click to show me</summary>

```python
--8<-- "docs/tutorials/python/tutorial_scripts/move_copy_migrate.py"
```

```bash
--8<-- "docs/tutorials/python/tutorial_scripts/move_copy_migrate.sh"
```
</details>

## References used in this guide

- [File][file-reference-sync]
- [File.copy][synapseclient.models.File.copy]
- [Folder][folder-reference-sync]
- [Project][project-reference-sync]
- [Project.get_upload_destination][synapseclient.models.Project.get_upload_destination]
- [syn.login][synapseclient.Synapse.login]
- [Custom Storage Locations Documentation](https://help.synapse.org/docs/Custom-Storage-Locations.2048327803.html)

## See also

- [Migration](../tutorials/python/migration.md): the full migration process and its options
- [Storage Location](../tutorials/python/storage_location.md): how to create and use storage locations
- [Storage Location Architecture](../explanations/storage_location_architecture.md): how storage locations work
- [Access Control](../explanations/access_control.md): how sharing settings and permissions work
