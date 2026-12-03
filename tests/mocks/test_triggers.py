import json
import unittest
import responses
from kbcstorage.triggers import Triggers
from .triggers_responses import (
    list_response,
    detail_response,
    create_response,
    update_response,
    detail_response_with_authority_record,
    create_response_with_authority_record,
)


class TestTriggersWithMocks(unittest.TestCase):
    def setUp(self):
        token = 'dummy_token'
        base_url = 'https://connection.keboola.com/'
        self.triggers = Triggers(base_url, token)

    @responses.activate
    def test_list(self):
        """
        triggers mocks list correctly.
        """
        responses.add(
            responses.Response(
                method='GET',
                url='https://connection.keboola.com/v2/storage/triggers',
                json=list_response
            )
        )
        triggers_list = self.triggers.list()
        assert isinstance(triggers_list, list)

    @responses.activate
    def test_detail_by_id(self):
        """
        triggers mocks detail by integer id correctly.
        """
        responses.add(
            responses.Response(
                method='GET',
                url='https://connection.keboola.com/v2/storage/triggers/3',
                json=detail_response
            )
        )
        trigger_id = '3'
        trigger_detail = self.triggers.detail(trigger_id)
        assert trigger_detail['id'] == '3'

    @responses.activate
    def test_delete(self):
        """
        Triggers mock deletes trigger by id.
        """
        responses.add(
            responses.Response(
                method='DELETE',
                url='https://connection.keboola.com/v2/storage/triggers/1',
                json={}
            )
        )
        trigger_id = 1
        deleted_detail = self.triggers.delete(trigger_id)
        assert deleted_detail is None

    @responses.activate
    def test_update(self):
        """
        Triggers mock update trigger by id.
        """
        responses.add(
            responses.Response(
                method='PUT',
                url='https://connection.keboola.com/v2/storage/triggers/1',
                json=update_response
            )
        )
        trigger_id = 1
        updated_detail = self.triggers.update(trigger_id, runWithTokenId=100)
        assert updated_detail['id'] == '3'

    @responses.activate
    def test_create(self):
        """
        Triggers mock creates new trigger.
        """
        responses.add(
            responses.Response(
                method='POST',
                url='https://connection.keboola.com/v2/storage/triggers',
                json=create_response
            )
        )
        created_detail = self.triggers.create(
            runWithTokenId=123,
            component="orchestration",
            configurationId=123,
            coolDownPeriodMinutes=20,
            tableIds=[
                "in.c-test.watched-1",
                "in.c-prod.watched-5"
            ]
        )
        assert created_detail['runWithTokenId'] == 123

    @responses.activate
    def test_create_with_positional_arguments(self):
        """
        Triggers mock creates a new trigger when all arguments are positional.
        """
        responses.add(
            responses.Response(
                method='POST',
                url='https://connection.keboola.com/v2/storage/triggers',
                json=create_response
            )
        )
        created_detail = self.triggers.create(
            123,
            "orchestration",
            123,
            20,
            ["in.c-test.watched-1"]
        )
        assert created_detail['runWithTokenId'] == 123

    @responses.activate
    def test_create_without_run_with_token(self):
        """
        Triggers mock creates a trigger on an authority record without a
        run-with token, leaving the key out of the request body.
        """
        responses.add(
            responses.Response(
                method='POST',
                url='https://connection.keboola.com/v2/storage/triggers',
                json=create_response_with_authority_record
            )
        )
        created_detail = self.triggers.create(
            component="orchestration",
            configurationId="config-200",
            coolDownPeriodMinutes=15,
            tableIds=["in.c-test.watched-2"]
        )
        request_body = json.loads(responses.calls[0].request.body)
        assert 'runWithTokenId' not in request_body
        assert request_body == {
            "component": "orchestration",
            "configurationId": "config-200",
            "coolDownPeriodMinutes": 15,
            "tableIds": ["in.c-test.watched-2"]
        }
        assert created_detail['runWithTokenId'] is None
        assert created_detail['authorityRecordId'] == 'authority-record-200'

    def test_create_requires_fields(self):
        """
        Triggers create raises a clear error when a required field is missing.
        """
        with self.assertRaises(ValueError) as ctx:
            self.triggers.create(component="orchestration")
        message = str(ctx.exception)
        for field in ('configurationId', 'coolDownPeriodMinutes', 'tableIds'):
            assert field in message
        assert 'runWithTokenId' not in message

    @responses.activate
    def test_update_without_run_with_token(self):
        """
        Triggers mock updates a trigger on an authority record without sending
        a run-with token.
        """
        responses.add(
            responses.Response(
                method='PUT',
                url='https://connection.keboola.com/v2/storage/triggers/4',
                json=detail_response_with_authority_record
            )
        )
        updated_detail = self.triggers.update(4, coolDownPeriodMinutes=15)
        request_body = responses.calls[0].request.body
        assert 'runWithTokenId' not in request_body
        assert 'coolDownPeriodMinutes=15' in request_body
        assert updated_detail['runWithTokenId'] is None
        assert updated_detail['authorityRecordId'] == 'authority-record-200'

    @responses.activate
    def test_detail_with_authority_record(self):
        """
        Triggers mock returns a trigger on an authority record with a null
        run-with token and the authority record id.
        """
        responses.add(
            responses.Response(
                method='GET',
                url='https://connection.keboola.com/v2/storage/triggers/4',
                json=detail_response_with_authority_record
            )
        )
        trigger_detail = self.triggers.detail('4')
        assert trigger_detail['runWithTokenId'] is None
        assert trigger_detail['authorityRecordId'] == 'authority-record-200'
