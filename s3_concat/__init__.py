import logging

import boto3

from .multipart_upload_job import MultipartUploadJob
from .utils import _chunk_by_size, _convert_to_bytes, _create_s3_client, _threads

logger = logging.getLogger(__name__)


class S3Concat:
    def __init__(
        self,
        bucket,
        key,
        min_file_size,
        content_type="application/octet-stream",
        source_bucket=None,
        session=boto3.session.Session(),
        s3_client_kwargs=None,
        s3_client=None,
        delimiter=None,
        kms_key_id=None,
    ):
        self.target_bucket = bucket
        self.source_bucket = source_bucket or bucket
        self.key = key
        self.min_file_size = _convert_to_bytes(min_file_size)
        self.content_type = content_type
        if kms_key_id is not None and not kms_key_id.strip():
            raise ValueError("kms_key_id cannot be empty")
        self.kms_key_id = kms_key_id
        self.all_files = []
        self.s3 = s3_client or _create_s3_client(
            session, s3_client_kwargs=s3_client_kwargs
        )
        self.delimiter = delimiter

    def concat(self, small_parts_threads=1, main_threads=1):
        grouped_parts_list = _chunk_by_size(self.all_files, self.min_file_size)
        logger.info("Created {} concatenation groups".format(len(grouped_parts_list)))

        def process_uploads(part_data):
            upload_resp = MultipartUploadJob(
                self.target_bucket,
                self.key,
                part_data,
                self.s3,
                source_bucket=self.source_bucket,
                small_parts_threads=small_parts_threads,
                add_part_number=self.min_file_size is not None,
                content_type=self.content_type,
                delimiter=self.delimiter,
                kms_key_id=self.kms_key_id,
            )
            return upload_resp.result_filepath

        part_keys = _threads(main_threads, grouped_parts_list, process_uploads)
        return part_keys

    def add_files(self, prefix):
        def resp_to_filelist(resp):
            return [(x["Key"], x["Size"]) for x in resp["Contents"]]

        objects_list = []
        resp = self.s3.list_objects(Bucket=self.source_bucket, Prefix=prefix)
        objects_list.extend(resp_to_filelist(resp))
        logger.info("Found {} objects so far".format(len(objects_list)))
        while resp["IsTruncated"]:
            last_key = objects_list[-1][0]
            resp = self.s3.list_objects(
                Bucket=self.source_bucket, Prefix=prefix, Marker=last_key
            )
            objects_list.extend(resp_to_filelist(resp))
            logger.info("Found {} objects so far".format(len(objects_list)))

        self.all_files.extend(objects_list)

    def add_file(self, key):
        resp = self.s3.head_object(Bucket=self.source_bucket, Key=key)
        self.all_files.append((key, resp["ContentLength"]))
