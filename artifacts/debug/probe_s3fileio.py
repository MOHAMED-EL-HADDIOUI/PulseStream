"""Probe iceberg-flink-runtime jar: does it contain S3FileIO and the AWS SDK?"""

import zipfile
from pathlib import Path

jar = Path(__file__).parent / "iceberg-flink-runtime.jar"
names = zipfile.ZipFile(jar).namelist()

s3fio = [n for n in names if "S3FileIO" in n]
awssdk = [n for n in names if n.startswith("software/amazon/awssdk/")]
iceberg_aws = [n for n in names if n.startswith("org/apache/iceberg/aws/")]
print("S3FileIO entries:", s3fio[:3])
print("iceberg-aws class count:", len(iceberg_aws))
print("software.amazon.awssdk class count:", len(awssdk))
print("total entries:", len(names))
