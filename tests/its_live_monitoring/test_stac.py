import json
from io import BytesIO
from unittest.mock import patch

import pytest
import requests

import stac


ITEMS_ENDPOINT = 'https://example.com/collections/its-live/items'
API_TOKEN = 'test-api-token'
BUCKET = 'test-bucket'
KEY = 'products/test-item.stac.json'


@pytest.fixture
def stac_item():
    return {
        'type': 'Feature',
        'stac_version': '1.0.0',
        'id': 'test-item',
        'collection': 'its-live',
        'geometry': None,
        'properties': {
            'datetime': '2024-01-01T00:00:00Z',
        },
        'links': [],
        'assets': {},
    }


@pytest.fixture
def stac_config(monkeypatch):
    monkeypatch.setattr(stac.config, 'STAC_API_TOKEN', API_TOKEN)
    monkeypatch.setattr(
        stac.config, 'STAC_ITEMS_ENDPOINT', ITEMS_ENDPOINT
    )
    monkeypatch.setattr(stac.config, 'STAC_EXISTS_OK', False)


@pytest.mark.parametrize('status_code', [200, 404, 500])
def test_update_stac_item_in_catalog(
    stac_item, stac_config, status_code
):
    response = requests.Response()
    response.status_code = status_code

    with patch('stac.requests.put', return_value=response) as mock_put:
        if status_code == 200:
            result = stac.update_stac_item_in_catalog(
                stac_item, ITEMS_ENDPOINT
            )
            assert result is response
        else:
            with pytest.raises(requests.exceptions.HTTPError) as exc:
                stac.update_stac_item_in_catalog(
                    stac_item, ITEMS_ENDPOINT
                )

            assert exc.value.response is response

        mock_put.assert_called_once_with(
            url=f'{ITEMS_ENDPOINT}/{stac_item["id"]}',
            headers={'X-API-Key': API_TOKEN},
            json=stac_item,
        )


@pytest.mark.parametrize('status_code', [201, 400, 409, 500])
def test_add_stac_item_to_catalog(
    stac_item, stac_config, status_code
):
    response = requests.Response()
    response.status_code = status_code

    with patch('stac.requests.post', return_value=response) as mock_post:
        if status_code == 201:
            result = stac.add_stac_item_to_catalog(
                stac_item, ITEMS_ENDPOINT
            )
            assert result is response
        else:
            with pytest.raises(requests.exceptions.HTTPError) as exc:
                stac.add_stac_item_to_catalog(
                    stac_item, ITEMS_ENDPOINT
                )

            assert exc.value.response is response

        mock_post.assert_called_once_with(
            url=ITEMS_ENDPOINT,
            headers={'X-API-Key': API_TOKEN},
            json=stac_item,
        )


@pytest.mark.parametrize(
    'key, is_stac_item',
    [
        ('products/test-item.stac.json', True),
        ('products/test-item.json', False),
        ('products/test-item.nc', False),
        ('products/test-item.png', False),
    ],
)
def test_stac_item_from_record(stac_item, key, is_stac_item):
    record = {
        'eventName': 'ObjectCreated:Put',
        's3': {
            'bucket': {'name': BUCKET},
            'object': {'key': key},
        },
    }

    response = {
        'Body': BytesIO(json.dumps(stac_item).encode('utf-8'))
    }

    with patch(
        'stac.s3.get_object', return_value=response
    ) as mock_get_object:
        result = stac.stac_item_from_record(record)

        if is_stac_item:
            assert result == stac_item
            mock_get_object.assert_called_once_with(
                Bucket=BUCKET,
                Key=key,
            )
        else:
            assert result is None
            mock_get_object.assert_not_called()


@pytest.mark.parametrize('use_s3', [True, False])
def test_stac_item_from_uri(stac_item, tmp_path, use_s3):
    item_content = json.dumps(stac_item)

    response = {
        'Body': BytesIO(item_content.encode('utf-8'))
    }

    with patch(
        'stac.s3.get_object', return_value=response
    ) as mock_get_object:
        if use_s3:
            uri = f's3://{BUCKET}/{KEY}'
        else:
            item_path = tmp_path / 'test-item.stac.json'
            item_path.write_text(item_content, encoding='utf-8')
            uri = str(item_path)

        result = stac.stac_item_from_uri(uri)

        assert result == stac_item

        if use_s3:
            mock_get_object.assert_called_once_with(
                Bucket=BUCKET,
                Key=KEY,
            )
        else:
            mock_get_object.assert_not_called()


@pytest.mark.parametrize(
    'status_code, exists_ok, should_update, should_raise',
    [
        (201, False, False, False),
        (201, True,  False, False),
        (409, False, False, True),
        (409, True,  True,  False),
        (400, False, False, True),
        (400, True,  False, True),
        (500, False, False, True),
        (500, True,  False, True),
        (None, True, False, True),
    ],
)
def test_ingest_stac_item(
    stac_item,
    stac_config,
    monkeypatch,
    status_code,
    exists_ok,
    should_update,
    should_raise,
):
    monkeypatch.setattr(stac.config, 'STAC_EXISTS_OK', exists_ok)

    with (
        patch('stac.add_stac_item_to_catalog') as mock_add,
        patch('stac.update_stac_item_in_catalog') as mock_update,
    ):
        if status_code is None:
            mock_add.side_effect = requests.exceptions.HTTPError(
                'HTTP error without a response'
            )
        else:
            response = requests.Response()
            response.status_code = status_code

            if status_code >= 400:
                mock_add.side_effect = requests.exceptions.HTTPError(
                    f'HTTP {status_code}',
                    response=response,
                )
            else:
                mock_add.return_value = response

        if should_raise:
            with pytest.raises(requests.exceptions.HTTPError):
                stac.ingest_stac_item(stac_item)
        else:
            assert stac.ingest_stac_item(stac_item) is None

        mock_add.assert_called_once_with(
            stac_item,
            items_endpoint=ITEMS_ENDPOINT,
        )

        if should_update:
            mock_update.assert_called_once_with(
                stac_item,
                items_endpoint=ITEMS_ENDPOINT,
            )
        else:
            mock_update.assert_not_called()


def test_lambda_handler(stac_item):
    s3_notification = {
        'Records': [
            {
                'eventName': 'ObjectCreated:Put',
                's3': {
                    'bucket': {'name': BUCKET},
                    'object': {'key': KEY},
                },
            },
        ],
    }

    sns_notification = {
        'Type': 'Notification',
        'Message': json.dumps(s3_notification),
    }

    event = {
        'Records': [
            {
                'messageId': 'test-message-id',
                'body': json.dumps(sns_notification),
            },
        ],
    }

    with (
        patch(
            'stac.stac_item_from_record',
            return_value=stac_item,
        ) as mock_from_record,
        patch('stac.ingest_stac_item') as mock_ingest,
    ):
        result = stac.lambda_handler(event, None)

        assert result == {'batchItemFailures': []}

        mock_from_record.assert_called_once_with(
            s3_notification['Records'][0]
        )
        mock_ingest.assert_called_once_with(stac_item)
