"""Simple module to POST STAC Item JSONs to the ITS_LIVE catalog."""

import argparse
import json
import logging
import sys
from pathlib import Path

import boto3
import requests
from botocore import UNSIGNED
from botocore.config import Config

import config


log = logging.getLogger('its_live_monitoring.stac')
log.setLevel(config.LOGGING_LEVEL)

s3 = boto3.client('s3', config=Config(signature_version=UNSIGNED))


def _get_stac_api_auth_headers() -> dict:
    if config.STAC_API_TOKEN is None:
        raise ValueError('Please provide STAC item ingest credentials via the STAC_API_TOKEN environment variable.')

    return {'X-API-Key': config.STAC_API_TOKEN}


def _ensure_items_endpoint(items_endpoint: str) -> str:
    try:
        items_endpoint = items_endpoint.rstrip('/')
        assert items_endpoint.endswith('/items')
        return items_endpoint
    except (AttributeError, AssertionError):
        raise ValueError(
            'Please provide a STAC item ingest endpoint, which will typically look like:\n'
            '   `https://<STAC_API>/collections/<COLLECTION>/items`\n'
            f'You provided: {items_endpoint}'
        )


def update_stac_item_in_catalog(stac_item: dict, items_endpoint: str) -> requests.Response:
    """Update STAC item already in a collection in a STAC catalog.

    Args:
        stac_item: The updated STAC item JSON.
        items_endpoint: URI to the STAC items endpoint for the STAC collection you want to add items to.

    Returns:
        The STAC catalog API response.

    Raises:
        requests.exceptions.HTTPError, if an HTTP error occurs.
    """
    items_endpoint = _ensure_items_endpoint(items_endpoint)
    url = f'{items_endpoint}/{stac_item["id"]}'
    headers = _get_stac_api_auth_headers()

    response = requests.put(url=url, headers=headers, json=stac_item)
    response.raise_for_status()

    return response


def add_stac_item_to_catalog(stac_item: dict, items_endpoint: str) -> requests.Response:
    """Add STAC item to a collection in a STAC catalog.

    Args:
        stac_item: The new STAC item JSON.
        items_endpoint: URI to the STAC items endpoint for the STAC collection you want to add items to.

    Returns:
        The STAC catalog API response.

    Raises:
        requests.exceptions.HTTPError, if an HTTP error occurs.
    """
    items_endpoint = _ensure_items_endpoint(items_endpoint)
    headers = _get_stac_api_auth_headers()

    response = requests.post(url=items_endpoint, headers=headers, json=stac_item)
    response.raise_for_status()

    return response


def stac_item_from_record(record: dict) -> dict | None:
    """Load STAC item JSON specified in an S3 Bucket Event record.

    Args:
        record: The S3 Bucket Event record contained in a S3 Bucket Events notification message.

    Returns: The deserialized STAC item JSON.
    """
    bucket = record['s3']['bucket']['name']
    key = record['s3']['object']['key']

    if not key.endswith('.stac.json'):
        log.debug(f'Skipping! Message did not contain a STAC item: s3://{bucket}/{key}')
        return None

    log.info(f'loading STAC item from s3://{bucket}/{key}')
    response = s3.get_object(Bucket=bucket, Key=key)

    return json.loads(response['Body'].read().decode('utf-8'))


def stac_item_from_uri(item_uri: str) -> dict:
    """Load STAC item JSON from an S3 URI or local path.

    Args:
        item_uri: S3 URI (s3://*.stac.json) or local path (./*.stac.json)

    Returns: The deserialized STAC item JSON.
    """
    log.info(f'Loading STAC item from {item_uri}')
    if item_uri.startswith('s3://'):
        bucket, key = item_uri.removeprefix('s3://').split('/', 1)
        response = s3.get_object(Bucket=bucket, Key=key)
        item_content = response['Body'].read().decode('utf-8')
    else:
        item_content = Path(item_uri).read_text()

    return json.loads(item_content)


def ingest_stac_item(item: dict) -> None:
    """POST or PUT STAC item JSON to catalog for ingest.

    Args:
        item: JSON dictionary of the STAC item to ingest.
    """
    log.info(f'Adding {item["id"]} to {config.STAC_ITEMS_ENDPOINT}')
    try:
        add_stac_item_to_catalog(item, items_endpoint=config.STAC_ITEMS_ENDPOINT)
    except requests.exceptions.HTTPError as e:
        if e.response is not None and e.response.status_code == 409 and config.STAC_EXISTS_OK:
            log.info(f'Exists! Updating {item["id"]} in {config.STAC_ITEMS_ENDPOINT}')
            update_stac_item_in_catalog(item, items_endpoint=config.STAC_ITEMS_ENDPOINT)
        else:
            raise


def lambda_handler(event: dict, context: object) -> dict:
    """STAC posting lambda function.

    Accepts an event with SQS records for newly published STAC items and POSTs each item.

    Args:
        event: The event dictionary that contains the parameters sent when this function is invoked.
        context: The context in which is function is called.

    Returns:
        AWS SQS batchItemFailures JSON response including messages that failed to be processed
    """
    batch_item_failures = []
    for event_record in event['Records']:
        try:
            body = json.loads(event_record['body'])
            message = json.loads(body['Message'])

            for s3_record in message['Records']:
                if s3_record['eventName'].startswith('ObjectCreated'):
                    item = stac_item_from_record(s3_record)
                    if item is not None:
                        ingest_stac_item(item)
                else:
                    # TODO: handle ObjectRemoved (user initiated) and/or LifecycleExpiration events by DELETE-ing items from the STAC catalog?
                    raise ValueError(f'Unsupported event type {s3_record["eventName"]}')
        except Exception:
            log.exception(f'Could not process message {event_record["messageId"]}')
            batch_item_failures.append({'itemIdentifier': event_record['messageId']})
    return {'batchItemFailures': batch_item_failures}


def main() -> None:
    """Command Line wrapper around `process_stac_item`."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    parser.add_argument('item_uri', help='STAC item URI (s3:// or local path)')
    parser.add_argument(
        '-v', '--verbose', action='count', default=0, help='Increase the logging verbosity. Can be used multiple times.'
    )
    args = parser.parse_args()

    logging.basicConfig(stream=sys.stdout, format='%(asctime)s - %(levelname)s - %(message)s', level=logging.INFO)
    if args.verbose > 0:
        log.setLevel(logging.DEBUG)
    if args.verbose < 2:
        import asf_search

        asf_logger = logging.getLogger(asf_search.__name__)
        asf_logger.disabled = True

    log.debug(' '.join(sys.argv))
    item = stac_item_from_uri(args.item_uri)
    ingest_stac_item(item)


if __name__ == '__main__':
    main()
