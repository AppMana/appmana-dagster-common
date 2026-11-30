# appmana-dagster-common

Reusable, repository-agnostic Dagster infrastructure components shared across AppMana pipelines:

- **`appmana_dagster_common.storage`**:
  - `DirectoryTreeIOManager` & `DirectoryIOManager` (`ConfigurableIOManagerFactory`) for storing asset directory trees on S3/SeaweedFS or any fsspec filesystem (`memory://`, local).
  - MD5 ETag diff sync (`s3_sync_tree`): skips re-uploading unchanged files when `(Size, ETag)` matches S3.
  - Bounded in-flight futures (`max_in_flight=128`) with direct `put_object`/`get_object` for files `<= 8 MiB` and `upload_file`/`download_file` for large files.
  - Thread-safe cached `s3_client()`, 1,000-key batched stale-object deletion, post-upload completeness verification, accurate pre-cleanup `files` metadata, and leak-free `finally:` scratch cleanup.
- **`appmana_dagster_common.automation`**:
  - `StepRetryable`: retries `CANCELED` runs (e.g. deploy/reload interruptions) once and `FAILURE` runs once when `DAGSTER_CURRENT_IMAGE` advances, without looping on the same failing image.
  - `data_retry_condition()` and `eager_data_condition()` builders for both partitioned and unpartitioned assets.
- **`appmana_dagster_common.patches`**:
  - Version-checked `dagster-io/dagster#34051` patch for partitioned observable source data versions (`apply()`, `check()`).
