# AWS Glue CSV-to-JSON MQ Pipeline

This repository contains a public-safe example of an AWS Glue pipeline that:

1. Downloads delimited files from an SFTP server.
2. Uploads them into Amazon S3.
3. Reads the files from S3 in a second Glue job.
4. Converts each row into a JSON message.
5. Publishes each message to a message queue (AWS MQ for this project).
6. Orchestrates the jobs with AWS Step Functions.

## Project structure

```text
public_glue_repo/
├── config/
│   └── config.example.ini
├── src/
│   ├── csv_to_json_mq_publisher.py
│   └── sftp_to_s3_ingestion.py
├── requirements.txt
├── step_function.json
├── .gitignore
└── README.md
```


## Glue jobs

### 1) `SFTP File Ingestion`
Reads matching files from SFTP and uploads them to S3.

### 2) `S3(CSV) to MQ Publisher`
Reads staged files from S3, converts rows to JSON, publishes them to MQ, and archives processed files.

## Third-party dependencies for Glue

For AWS Glue, you typically provide third-party libraries in one of these ways:

### Option A: Glue job parameters
Upload wheel files or a zipped dependency bundle to S3 and reference them in the Glue job.

Common approaches:
- `--additional-python-modules` for supported packages/versions
- `--extra-py-files` for `.zip`, `.whl`, or egg bundles in S3

### Option B: Package locally
Create a `wheels/` folder and upload package artifacts to S3, then reference them in the Glue job configuration.

Example packages needed here:
- `paramiko`
- `stomp.py`
