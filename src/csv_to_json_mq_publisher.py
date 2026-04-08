import sys
import json
import logging
import re
import time
import configparser

import boto3
import pandas as pd
import stomp
from awsglue.utils import getResolvedOptions

args = getResolvedOptions(sys.argv, ['s3_bucket_name', 'ConfigFilePath'])
CONFIG_FILE_PATH = args['ConfigFilePath']
S3_BUCKET_NAME = args['s3_bucket_name']
CONFIG_LOCAL_PATH = '/tmp/config_file.ini'

s3_client = boto3.client('s3')

logger = logging.getLogger()
logger.setLevel(logging.INFO)


class MessageQueueListener(stomp.ConnectionListener):
    def on_message(self, frame):
        logger.info('Received a message: %s', frame.body)

    def on_error(self, frame):
        logger.error('Message queue error: %s', frame.body)

    def on_heartbeat_timeout(self):
        logger.error('Heartbeat timeout')



def get_mq_connection(config):
    try:
        broker_host = config.get('MQPARAM', 'broker_host')
        broker_port = config.getint('MQPARAM', 'broker_port')
        username = config.get('MQPARAM', 'username')
        password = config.get('MQPARAM', 'password')

        conn = stomp.Connection([(broker_host, broker_port)])
        conn.set_ssl(for_hosts=[(broker_host, broker_port)])
        conn.set_listener('', MessageQueueListener())
        conn.connect(username, password, wait=True)
        logger.info('Message queue connection successful')
        return conn
    except Exception as exc:
        logger.error('Failed to connect to MQ: %s', exc)
        raise



def convert_to_json_publish_to_mq(file_name, header_column_num, header_key, config):
    logger.info('Started processing %s', file_name)
    conn = None
    try:
        queue_name = config.get('MQPARAM', 'queue_name')
        rowcount = 0
        feed_csv = pd.DataFrame(pd.read_csv(file_name, sep='|', header=0))
        feed_csv.rename(columns=lambda x: x.strip(), inplace=True)
        header = feed_csv.columns.to_list()

        if str(header[int(header_column_num)]) != header_key:
            logger.warning('Header validation failed. Expected %s in column %s for %s', header_key, header_column_num, file_name)
            return False

        json_data = feed_csv.to_json(orient='records')
        json_object = json.loads(json_data)
        conn = get_mq_connection(config)

        for row in json_object:
            rowcount += 1
            logger.info('Processing row %s', rowcount)
            message = json.dumps(row)
            conn.send(destination=queue_name, body=message)
            logger.info('Row %s published', rowcount)

        logger.info('Disconnecting MQ')
        conn.disconnect()
        return True
    except Exception as exc:
        logger.error('Unexpected error in convert_to_json_publish_to_mq: %s', exc)
        if conn:
            conn.disconnect()
        raise



def archive_s3_files(source_file_path, s3_archive_directory, file_status):
    try:
        copy_source = {'Bucket': S3_BUCKET_NAME, 'Key': source_file_path}
        s3_archive_path = s3_archive_directory + source_file_path.split('/')[-1]

        if file_status:
            s3_client.copy_object(CopySource=copy_source, Bucket=S3_BUCKET_NAME, Key=s3_archive_path)
            logger.info('%s archived to %s', source_file_path, s3_archive_path)
        else:
            s3_archive_path = s3_archive_path + '_notfed'
            s3_client.copy_object(CopySource=copy_source, Bucket=S3_BUCKET_NAME, Key=s3_archive_path)
            logger.info('%s archived to %s', source_file_path, s3_archive_path)

        while True:
            try:
                s3_client.head_object(Bucket=S3_BUCKET_NAME, Key=s3_archive_path)
                logger.info('%s found in bucket %s', s3_archive_path, S3_BUCKET_NAME)
                break
            except s3_client.exceptions.ClientError as exc:
                if exc.response['Error']['Code'] == '404':
                    logger.info('%s not found yet. Waiting...', s3_archive_path)
                    time.sleep(5)
                else:
                    raise

        s3_client.delete_object(Bucket=S3_BUCKET_NAME, Key=source_file_path)
    except Exception as exc:
        logger.error('Error archiving file %s: %s', source_file_path, exc)



def process_files_in_s3(config_file_path):
    filenames = []
    logger.info('Reading configuration')
    try:
        s3_client.download_file(S3_BUCKET_NAME, config_file_path, CONFIG_LOCAL_PATH)
        config = configparser.ConfigParser()
        config.read(CONFIG_LOCAL_PATH)

        s3_inbound_directory = config.get('AWSPARAM', 's3_inbound_directory')
        s3_archive_directory = config.get('AWSPARAM', 's3_archive_directory')
        header_key = config.get('FEEDPARAM', 'header_key')
        header_column_num = config.getint('FEEDPARAM', 'header_column_num')
        source_file_pattern = config.get('FEEDPARAM', 'source_file_pattern')
    except Exception as exc:
        logger.error('Unexpected error while accessing config file: %s', exc)
        sys.exit(1)

    try:
        response = s3_client.list_objects(Bucket=S3_BUCKET_NAME, Prefix=s3_inbound_directory)
        logger.info('Creating list of files in s3://%s/%s', S3_BUCKET_NAME, s3_inbound_directory)
        for obj in response.get('Contents', []):
            match = re.search(source_file_pattern, obj['Key'])
            if obj['Size'] != 0 and match:
                filenames.append(obj['Key'])
                logger.info('Queued file: %s', obj['Key'])

        if not filenames:
            raise FileNotFoundError(f'No files found for pattern {source_file_pattern!r}')

        filenames.sort()
        for key in filenames:
            file_to_process = f's3://{S3_BUCKET_NAME}/{key}'
            logger.info('Calling convert_to_json_publish_to_mq for %s', file_to_process)
            json_convert_status = convert_to_json_publish_to_mq(file_to_process, header_column_num, header_key, config)
            archive_s3_files(key, s3_archive_directory, json_convert_status)
    except Exception as exc:
        logger.error('Unexpected error in process_files_in_s3: %s', exc)
        sys.exit(1)



def main():
    logger.info('Calling process_files_in_s3')
    process_files_in_s3(CONFIG_FILE_PATH)


if __name__ == '__main__':
    main()
