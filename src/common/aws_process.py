"""`credential_process` helper: prints the host's current AWS credentials in the format the AWS SDKs expect.

Spark's Java S3 client cannot read an `aws login` session, boto3 can. config/aws-process.ini points the Java client
here, and it calls again when the credentials expire, so long-running jobs keep working. ~/.aws must be mounted.
"""

import json
import os
from datetime import UTC, datetime, timedelta

LIFETIME = timedelta(minutes=5)  # how long the caller may keep an answer before asking again


def main() -> None:
    # The caller's variables point back at this helper: drop them so boto3 reads the mounted ~/.aws
    os.environ.pop("AWS_CONFIG_FILE", None)
    os.environ.pop("AWS_SHARED_CREDENTIALS_FILE", None)
    import boto3

    credentials = boto3.Session(profile_name=os.environ.get("HOST_AWS_PROFILE") or None).get_credentials()
    if credentials is None:
        raise SystemExit("no AWS login found: run `aws login` on the host")
    c = credentials.get_frozen_credentials()
    out = {"Version": 1, "AccessKeyId": c.access_key, "SecretAccessKey": c.secret_key}
    if c.token:
        out["SessionToken"] = c.token
        out["Expiration"] = (datetime.now(UTC) + LIFETIME).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(json.dumps(out))


if __name__ == "__main__":
    main()
