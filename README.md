# Python S3 Concat

[![PyPI](https://img.shields.io/pypi/v/s3-concat.svg)](https://pypi.python.org/pypi/s3-concat)
[![PyPI](https://img.shields.io/pypi/l/s3-concat.svg)](https://pypi.python.org/pypi/s3-concat)  

S3 Concat is used to concatenate many small files in an s3 bucket into fewer larger files.

## Install

`pip install s3-concat`

## Usage

### Command Line

`$ s3-concat -h`

### Import

```python
from s3_concat import S3Concat

bucket = "YOUR_BUCKET_NAME"
path_to_concat = "PATH_TO_FILES_TO_CONCAT"
concatenated_file = "FILE_TO_SAVE_TO.json"
# Setting this to a size will always add a part number at the end of the file name
min_file_size = "50MB"  # ex: FILE_TO_SAVE_TO-1.json, FILE_TO_SAVE_TO-2.json, ...
# Setting this to None will concat all files into a single file
# min_file_size = None  ex: FILE_TO_SAVE_TO.json

# Init the job
job = S3Concat(bucket, concatenated_file, min_file_size,
               content_type="application/json",
              #  kms_key_id="alias/my-concat-key",  # For SSE-KMS on output objects
              #  source_bucket="SOURCE_BUCKET_NAME",  # For copying files from another bucket
              #  session=boto3.session.Session(),  # For custom aws session
              #  s3_client_kwargs={}  # Use to pass arguments allowed by the s3 client: https://boto3.amazonaws.com/v1/documentation/api/latest/reference/core/session.html
              # delimiter="\n",  # Will insert this delimiter between each file when concatenating. Warning, this will need to download all files no matter the size to add this delimiter
               )
# Add files, can call multiple times to add files from other directories
job.add_files(path_to_concat)
# Add a single file at a time
job.add_file("some/file_key.json")
# Only use small_parts_threads if you need to. See Advanced Usage section below.
job.concat(small_parts_threads=4, main_threads=2)
```

## Advanced Usage

Depending on your use case, you may want to use more threads then just 1.  

- `main_threads` is the number of threads to use when uploading files to s3. This will help when there are a lot of files that are already over the `min_file_size` that is set

- `small_parts_threads` is only used when the files you are trying to concat are less then 5MB. These are spawned from _inside_ of the `main_threads`. Due to the limitations of the s3 multipart_upload api (see _Limitations_ below) any files less then 5MB need to be downloaded locally, concated together, then re uploaded. By setting this thread count it will download the parts in parallel for faster creation of the concatenation process.  

The values set for these arguments depends on your use case and the system you are running this on.

### Server-side encryption with AWS KMS

Pass a KMS key ID, ARN, or alias as `kms_key_id` in Python or `--kms-key-id` on the command line. For example, to encrypt the output with `alias/my-concat-key`:

```sh
s3-concat --bucket my-bucket --folder input/ --output combined.txt --kms-key-id alias/my-concat-key
```

This applies to both single-file copies and multipart uploads. Omit the option to use the destination bucket's default encryption. For a key in another account, use its full ARN.

The caller needs `kms:GenerateDataKey` and `kms:Decrypt` on the destination key for multipart uploads, and `kms:Decrypt` on any KMS keys protecting the input files. See [Amazon S3 SSE-KMS permissions](https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingKMSEncryption.html).

## Limitations

This uses the multipart upload of s3 and its limits are https://docs.aws.amazon.com/AmazonS3/latest/dev/qfacts.html
