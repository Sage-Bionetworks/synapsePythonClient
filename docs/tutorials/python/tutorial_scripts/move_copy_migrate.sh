#!/usr/bin/env bash
# Here is where you'll find the command line step (Step 2) of Scenario 3a in the
# "Move, copy, or migrate files" guide. Steps 1 and 3 are in move_copy_migrate.py.
#
# WARNING: This changes where the data of every file in the folder is stored.
# Read the Migration tutorial and run against a test folder first.
set -euo pipefail

# --8<-- [start:migrate_setup]
# Replace these with the Synapse ID of the folder to migrate (printed in Step 1),
# and your storage location's ID
FOLDER_ID="syn4567890"
DEST_STORAGE_LOCATION_ID="12345"

# Migration keeps track of its progress in a local database file
mkdir -p ~/my_ad_project
MIGRATION_DB_PATH=~/my_ad_project/migration.db
# --8<-- [end:migrate_setup]

# --8<-- [start:migrate_dry_run]
# List what will be migrated, without migrating anything, and write the list
# to a CSV file to review
synapse migrate "$FOLDER_ID" "$DEST_STORAGE_LOCATION_ID" "$MIGRATION_DB_PATH" \
    --file_version_strategy all \
    --csv_log_path ~/my_ad_project/migration_index.csv \
    --dryRun
# --8<-- [end:migrate_dry_run]

# --8<-- [start:migrate_data]
# Migrate the data of every version of every file in the folder.
# This asks you to confirm first.
synapse migrate "$FOLDER_ID" "$DEST_STORAGE_LOCATION_ID" "$MIGRATION_DB_PATH" \
    --file_version_strategy all \
    --csv_log_path ~/my_ad_project/migration_result.csv
# --8<-- [end:migrate_data]
