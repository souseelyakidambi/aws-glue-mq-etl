import sys
import os
from datetime import datetime
import configparser
import logging

import boto3
import paramiko
from awsglue.utils import getResolvedOptions

# Glue job arguments
args = getResolvedOptions(sys.argv, ['s3_bucket_name', 'ConfigFilePath'])
CONFIG_FILE_PATH = args['ConfigFilePath']
S3_BUCKET_NAME = args['s3_bucket_name']
CONFIG_LOCAL_PATH = '/tmp/config_file.ini'

s3_client = boto3.client('s3')

logger = logging.getLogger()
logger.setLevel(logging.INFO)


def get_list_of_files(sftp, remote_directory, filename_prefix):
    logger.info('Listing files in SFTP directory: %s', remote_directory)
    files = []
    try:
        for file_attr in sftp.listdir_attr(remote_directory):
            if file_attr.filename.startswith(filename_prefix):
                files.append(file_attr)
                logger.info('Matched remote file: %s', file_attr.filename)
    except Exception as exc:
        logger.error('Unexpected error listing files in SFTP: %s', exc)
        raise
    return files


def download_sftp_to_aws_tmp(remote_file_path, aws_local_path, sftp):
    try:
        sftp.get(remote_file_path, aws_local_path)
        logger.info('%s Downloaded file %s to %s', datetime.now(), remote_file_path, aws_local_path)
    except Exception as exc:
        logger.error('Error downloading file from SFTP to /tmp: %s', exc)
        raise


def upload_files_to_s3(aws_local_path, bucket_name, s3_path, remote_file_size):
    try:
        logger.info('Uploading file to s3://%s/%s', bucket_name, s3_path)
        s3_client.upload_file(aws_local_path, bucket_name, s3_path)

        s3_object = s3_client.head_object(Bucket=bucket_name, Key=s3_path)
        s3_file_size = s3_object['ContentLength']

        if remote_file_size == s3_file_size:
            os.remove(aws_local_path)
            logger.info('Removed temporary file %s', aws_local_path)
            return True
        logger.error('File size mismatch. remote=%s s3=%s', remote_file_size, s3_file_size)
        return False
    except Exception as exc:
        logger.error('Unexpected error uploading file to S3: %s', exc)
        raise


def get_files_sftp_s3(config_file_path):
    logger.info('Reading configuration')
    try:
        s3_client.download_file(S3_BUCKET_NAME, config_file_path, CONFIG_LOCAL_PATH)
        config = configparser.ConfigParser()
        config.read(CONFIG_LOCAL_PATH)

        hostname = config.get('SFTPPARAM', 'hostname')
        port = config.getint('SFTPPARAM', 'port')
        username = config.get('SFTPPARAM', 'username')
        password = config.get('SFTPPARAM', 'password')
        remote_directory = config.get('SFTPPARAM', 'remote_directory')

        s3_inbound_directory = config.get('AWSPARAM', 's3_inbound_directory')
        source_file_pattern = config.get('FEEDPARAM', 'source_file_pattern')
    except Exception as exc:
        logger.error('Unexpected error while accessing config file: %s', exc)
        sys.exit(1)

    logger.info('Initializing SFTP connection to %s', hostname)
    transport = None
    sftp = None
    try:
        transport = paramiko.Transport((hostname, port))
        transport.connect(username=username, password=password)
        sftp = paramiko.SFTPClient.from_transport(transport)
        logger.info('Connected to SFTP server')

        remote_files = get_list_of_files(sftp, remote_directory, source_file_pattern)
        if not remote_files:
            raise FileNotFoundError(f'No files found with prefix {source_file_pattern!r} in {remote_directory}')

        for file_attr in remote_files:
            logger.info('%s Started processing file %s', datetime.now(), file_attr.filename)
            remote_file_size = file_attr.st_size
            aws_local_path = os.path.join('/tmp', file_attr.filename)
            remote_file_path = os.path.join(remote_directory, file_attr.filename)
            s3_path = f'{s3_inbound_directory}{file_attr.filename}'

            download_sftp_to_aws_tmp(remote_file_path, aws_local_path, sftp)
            upload_s3_status = upload_files_to_s3(aws_local_path, S3_BUCKET_NAME, s3_path, remote_file_size)
            if upload_s3_status:
                logger.info('File uploaded to %s and ready for processing', s3_path)
            else:
                logger.error('Upload verification failed for %s', file_attr.filename)
    except Exception as exc:
        logger.error('Unexpected error downloading files: %s', exc)
        sys.exit(1)
    finally:
        if sftp:
            sftp.close()
        if transport:
            transport.close()
        logger.info('SFTP connection closed')


def main():
    logger.info('Calling get_files_sftp_s3')
    get_files_sftp_s3(CONFIG_FILE_PATH)


if __name__ == '__main__':
    main()
