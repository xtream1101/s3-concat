import logging

from .utils import MIN_S3_SIZE, _chunk_by_size, _threads

logger = logging.getLogger(__name__)


class MultipartUploadJob:
    def __init__(
        self,
        bucket,
        result_filepath,
        data_input,
        s3,
        source_bucket=None,
        small_parts_threads=1,
        add_part_number=True,
        content_type="application/octet-stream",
        delimiter=None,
        kms_key_id=None,
    ):
        # s3 cannot be a class var because the Pool cannot pickle it
        # threading support comming soon
        self.target_bucket = bucket
        self.source_bucket = source_bucket or bucket
        self.part_number, self.parts_list = data_input
        self.content_type = content_type
        self.small_parts_threads = small_parts_threads
        self.delimiter = delimiter
        self.encryption_args = {}
        if kms_key_id is not None:
            self.encryption_args = {
                "ServerSideEncryption": "aws:kms",
                "SSEKMSKeyId": kms_key_id,
            }

        if add_part_number:
            if "." in result_filepath.split("/")[-1]:
                # If there is a file extention, put the part number before it
                path_parts = result_filepath.rsplit(".", 1)
                self.result_filepath = "{}-{}.{}".format(
                    path_parts[0], self.part_number, path_parts[1]
                )
            else:
                self.result_filepath = "{}-{}".format(result_filepath, self.part_number)
        else:
            self.result_filepath = result_filepath

        if len(self.parts_list) == 1:
            # Perform a simple S3 copy since there is just a single file
            source = {"Bucket": self.source_bucket, "Key": self.parts_list[0][0]}
            resp = s3.copy_object(
                Bucket=self.target_bucket,
                CopySource=source,
                Key=self.result_filepath,
                **self.encryption_args,
            )
            msg = "Copied single file to {}".format(self.result_filepath)
            if logger.getEffectiveLevel() == logging.DEBUG:
                logger.debug("{}, got response: {}".format(msg, resp))
            else:
                logger.info(msg)

        elif len(self.parts_list) > 1:
            self.upload_id = self._start_multipart_upload(s3)
            parts_mapping = self._assemble_parts(s3)
            self._complete_concatenation(s3, parts_mapping)

    def _start_multipart_upload(self, s3):
        resp = s3.create_multipart_upload(
            Bucket=self.target_bucket,
            Key=self.result_filepath,
            ContentType=self.content_type,
            **self.encryption_args,
        )
        msg = "Started multipart upload for {}".format(self.result_filepath)
        if logger.getEffectiveLevel() == logging.DEBUG:
            logger.debug("{}, got response: {}".format(msg, resp))
        else:
            logger.info(msg)
        return resp["UploadId"]

    def _assemble_parts(self, s3):
        # TODO: Thread the loops in this function
        parts_mapping = []
        part_num = 0

        # If delimiter is provided, we need to download all parts to insert delimiters
        if self.delimiter is not None:
            # Treat all parts as local_parts if delimiter is provided
            local_parts = self.parts_list
            s3_parts = []
            logger.info(
                "Delimiter provided, downloading all parts to add delimiter between them"
            )
        else:
            # Normal behavior without delimiter - direct S3 copy for large files
            s3_parts = [
                {"Bucket": self.source_bucket, "Key": p[0]}
                for p in self.parts_list
                if p[1] > MIN_S3_SIZE
            ]
            local_parts = [p for p in self.parts_list if p[1] <= MIN_S3_SIZE]

        # assemble parts large enough for direct S3 copy (only if no delimiter)
        for part_num, source_part in enumerate(s3_parts, 1):
            resp = s3.upload_part_copy(
                Bucket=self.target_bucket,
                Key=self.result_filepath,
                PartNumber=part_num,
                UploadId=self.upload_id,
                CopySource=source_part,
            )
            msg = "Setup S3 part #{}, with path: {}".format(part_num, source_part)
            logger.debug("{}, got response: {}".format(msg, resp))

            # ceph doesn't return quoted etags
            etag = resp["CopyPartResult"]["ETag"].replace("'", "").replace('"', "")
            parts_mapping.append({"ETag": etag, "PartNumber": part_num})

        # assemble parts too small for direct S3 copy by downloading them,
        # combining them, and then reuploading them as the last part of the
        # multi-part upload (which is not constrained to the 5mb limit)

        # Concat the small_parts into the minium size then upload
        # this way not to much data is kept in memory
        def get_small_parts(data):
            part_num, part = data
            small_part_count = len(part[1])

            logger.debug(
                "Start sub-part #{} from {} files".format(part_num, small_part_count)
            )

            small_parts = []
            for p in part[1]:
                try:
                    small_parts.append(
                        s3.get_object(Bucket=self.source_bucket, Key=p[0])[
                            "Body"
                        ].read()
                    )
                except Exception as e:
                    logger.critical(
                        f"{e}: When getting {p[0]} from the bucket {self.source_bucket}"
                    )  # noqa: E501
                    raise

            if len(small_parts) > 0:
                # If delimiter is provided, join parts with delimiter in between
                if self.delimiter is not None:
                    delimiter_bytes = self.delimiter.encode("utf-8")
                    last_part = delimiter_bytes.join(small_parts)
                else:
                    last_part = b"".join(small_parts)

                small_parts = None  # cleanup
                resp = s3.upload_part(
                    Bucket=self.target_bucket,
                    Key=self.result_filepath,
                    PartNumber=part_num,
                    UploadId=self.upload_id,
                    Body=last_part,
                )
                msg = "Finish sub-part #{} from {} files".format(
                    part_num, small_part_count
                )
                logger.debug("{}, got response: {}".format(msg, resp))

                last_part = None
                # Handles both quoted and unquoted etags
                etag = resp["ETag"].replace("'", "").replace('"', "")
                return {"ETag": etag, "PartNumber": part_num}
            return {}

        data_to_thread = []
        for idx, data in enumerate(
            _chunk_by_size(local_parts, MIN_S3_SIZE * 2), start=1
        ):
            data_to_thread.append([part_num + idx, data])

        parts_mapping.extend(
            _threads(self.small_parts_threads, data_to_thread, get_small_parts)
        )

        # Sort part mapping by part number
        return sorted(parts_mapping, key=lambda i: i["PartNumber"])

    def _complete_concatenation(self, s3, parts_mapping):
        if len(parts_mapping) == 0:
            s3.abort_multipart_upload(
                Bucket=self.target_bucket,
                Key=self.result_filepath,
                UploadId=self.upload_id,
            )
            warn_msg = (
                "Aborted concatenation for file {}, with upload"
                " id #{} due to empty parts mapping"
            )
            logger.error(warn_msg.format(self.result_filepath, self.upload_id))
        else:
            parts = {"Parts": parts_mapping}
            s3.complete_multipart_upload(
                Bucket=self.target_bucket,
                Key=self.result_filepath,
                UploadId=self.upload_id,
                MultipartUpload=parts,
            )
            warn_msg = "Finished concatenation for file {}, with upload id #{}"
            logger.info(warn_msg.format(self.result_filepath, self.upload_id))
