import boto3
import pytest
from moto import mock_aws

from s3_concat import S3Concat
from s3_concat.cli import cli


###
# add_file
###
@mock_aws
def test_add_file():
    session = boto3.session.Session()
    s3 = session.client("s3")
    # Need to create the bucket since this is in Moto's 'virtual' AWS account
    s3.create_bucket(Bucket="my-bucket")
    s3.put_object(
        Bucket="my-bucket",
        Key="some_folder/thing1.json",
        Body=b'{"foo": "Test File Contents"}',
    )

    concat = S3Concat("my-bucket", "all_data.json", "10MB", session=session)
    concat.add_file("some_folder/thing1.json")

    assert concat.all_files == [("some_folder/thing1.json", 29)]


@mock_aws
def test_concat_text_file():
    session = boto3.session.Session()
    s3 = session.client("s3")
    # Need to create the bucket since this is in Moto's 'virtual' AWS account
    s3.create_bucket(Bucket="my-bucket")
    s3.put_object(
        Bucket="my-bucket",
        Key="some_folder/thing1.txt",
        Body=b"Thing1\n",
    )
    s3.put_object(
        Bucket="my-bucket",
        Key="some_folder/thing2.txt",
        Body=b"Thing2\n",
    )

    concat = S3Concat("my-bucket", "all_things.txt", None, session=session)
    concat.add_files("some_folder")
    concat.concat()

    concat_output = (
        s3.get_object(Bucket="my-bucket", Key="all_things.txt")["Body"]
        .read()
        .decode("utf-8")
    )

    assert concat_output == "Thing1\nThing2\n"


@mock_aws
def test_concat_text_file_with_delimeter():
    session = boto3.session.Session()
    s3 = session.client("s3")
    # Need to create the bucket since this is in Moto's 'virtual' AWS account
    s3.create_bucket(Bucket="my-bucket")
    s3.put_object(
        Bucket="my-bucket",
        Key="some_folder/thing1.txt",
        Body=b"Thing1\n",
    )
    s3.put_object(
        Bucket="my-bucket",
        Key="some_folder/thing2.txt",
        Body=b"Thing2\n",
    )

    concat = S3Concat(
        "my-bucket", "all_things.txt", None, session=session, delimiter="--"
    )
    concat.add_files("some_folder")
    concat.concat()

    concat_output = (
        s3.get_object(Bucket="my-bucket", Key="all_things.txt")["Body"]
        .read()
        .decode("utf-8")
    )

    assert concat_output == "Thing1\n--Thing2\n"


@mock_aws
def test_concat_gzip_content():
    """Create 2 gzip files, then use s3concat to create a single gzip file
    To test, un-compress and read contents of the concat'd file
    """
    import gzip
    import tempfile

    session = boto3.session.Session()
    s3 = session.client("s3")
    # Need to create the bucket since this is in Moto's 'virtual' AWS account
    s3.create_bucket(Bucket="my-bucket")

    file1 = tempfile.NamedTemporaryFile()
    with gzip.open(file1.name, "wb") as f:
        f.write(b"file 1 contents\n")
    s3.upload_file(file1.name, "my-bucket", "some_folder/thing1.gz")

    file2 = tempfile.NamedTemporaryFile()
    with gzip.open(file2.name, "wb") as f:
        f.write(b"file 2 contents\n")
    s3.upload_file(file2.name, "my-bucket", "some_folder/thing2.gz")

    concat = S3Concat("my-bucket", "all_data.gz", None, session=session)
    concat.add_files("some_folder")
    concat.concat()

    all_data_file = tempfile.NamedTemporaryFile()

    s3.download_file("my-bucket", "all_data.gz", all_data_file.name)

    with gzip.open(all_data_file.name, "rb") as f:
        content_output = f.read()

    assert content_output == b"file 1 contents\nfile 2 contents\n"


@pytest.mark.parametrize(
    "test_input,expected",
    [
        # Large file first
        (
            [
                ("fileB.json", 327172108),
                ("fileA.json", 22581358),
                ("fileC.json", 22581000),
            ],  # noqa: E501
            [
                (1, [("fileB.json", 327172108)]),
                (2, [("fileA.json", 22581358), ("fileC.json", 22581000)]),
            ],
        ),  # noqa: E501
        # Small file first
        (
            [
                ("fileA.json", 22581358),
                ("fileB.json", 327172108),
                ("fileC.json", 22581000),
            ],  # noqa: E501
            [
                (1, [("fileB.json", 327172108)]),
                (2, [("fileA.json", 22581358), ("fileC.json", 22581000)]),
            ],
        ),  # noqa: E501
    ],
)
def test_combine_logic(test_input, expected):
    from s3_concat.utils import _chunk_by_size

    min_file_size = 250 * 1024 * 1024  # 250MB
    assert _chunk_by_size(test_input, min_file_size) == expected


@mock_aws
def test_different_buckets():
    session = boto3.session.Session()
    s3 = session.client("s3")
    # Need to create the bucket since this is in Moto's 'virtual' AWS account
    s3.create_bucket(Bucket="output-bucket")
    s3.create_bucket(Bucket="input-bucket")
    s3.put_object(
        Bucket="input-bucket",
        Key="some_folder/thing1.txt",
        Body=b"Thing1\n",
    )
    s3.put_object(
        Bucket="input-bucket",
        Key="some_folder/thing2.txt",
        Body=b"Thing2\n",
    )

    concat = S3Concat(
        "output-bucket",
        "all_things.txt",
        "10MB",
        source_bucket="input-bucket",
        session=session,
    )
    concat.add_files("some_folder")
    concat.concat()

    concat_output = (
        s3.get_object(Bucket="output-bucket", Key="all_things-1.txt")["Body"]
        .read()
        .decode("utf-8")
    )

    assert concat_output == "Thing1\nThing2\n"


@pytest.mark.parametrize("kms_key_id", [None, "alias/concat-output"])
@mock_aws
def test_kms_key_for_copy_and_multipart_upload(kms_key_id):
    s3 = boto3.client("s3")
    s3.create_bucket(Bucket="input-bucket")
    s3.create_bucket(Bucket="output-bucket")
    job = S3Concat(
        "output-bucket",
        "combined.txt",
        "4B",
        source_bucket="input-bucket",
        s3_client=s3,
        kms_key_id=kms_key_id,
    )
    # The first file is copied on its own, the other two form a multipart upload.
    for key, body in [("a", b"large"), ("b", b"b"), ("c", b"c")]:
        s3.put_object(Bucket="input-bucket", Key=key, Body=body)
        job.add_file(key)

    job.concat(main_threads=2)

    for key, body in [("combined-1.txt", b"large"), ("combined-2.txt", b"bc")]:
        result = s3.get_object(Bucket="output-bucket", Key=key)
        assert result["Body"].read() == body
        assert result.get("SSEKMSKeyId") == kms_key_id
        if kms_key_id is not None:
            assert result["ServerSideEncryption"] == "aws:kms"
        else:
            assert result.get("ServerSideEncryption") != "aws:kms"


def test_empty_kms_key_id():
    with pytest.raises(ValueError, match="kms_key_id"):
        S3Concat("my-bucket", "combined.txt", None, kms_key_id=" ")


@mock_aws
def test_cli_kms_key_id(monkeypatch):
    s3 = boto3.client("s3")
    s3.create_bucket(Bucket="my-bucket")
    s3.put_object(Bucket="my-bucket", Key="input/a", Body=b"a")
    monkeypatch.setattr(
        "sys.argv",
        [
            "s3-concat",
            "--bucket",
            "my-bucket",
            "--folder",
            "input/",
            "--output",
            "combined.txt",
            "--kms-key-id",
            "alias/concat-output",
        ],
    )

    cli()

    result = s3.head_object(Bucket="my-bucket", Key="combined.txt")
    assert result["ServerSideEncryption"] == "aws:kms"
    assert result["SSEKMSKeyId"] == "alias/concat-output"
