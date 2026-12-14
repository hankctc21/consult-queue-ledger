from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock

from fastapi.testclient import TestClient
from redis.exceptions import ConnectionError

from queueboard import config
from queueboard.api import app


class PublishAndReadContractTest(TestCase):
    def setUp(self):
        self.producer = Mock()
        self.view = Mock()
        app.state.producer = self.producer
        app.state.view = self.view
        self.client = TestClient(app)  # No lifespan: the real broker and Redis run in integration.py.
        self.addCleanup(self.client.close)
        self.payload = {"ticket_id": "CASE-42", "version": 1, "queue": "general", "status": "waiting"}

    def test_acknowledged_publish_returns_broker_coordinates(self):
        record = SimpleNamespace(partition=lambda: 2, offset=lambda: 17)

        def enqueue(*args, on_delivery, **kwargs):
            self.producer.poll.side_effect = lambda _timeout: on_delivery(None, record)

        self.producer.produce.side_effect = enqueue
        response = self.client.post("/events", json=self.payload)
        self.assertEqual(response.status_code, 202)
        self.assertEqual(response.json(), {"ticket_id": "CASE-42", "partition": 2, "offset": 17})
        self.assertEqual(self.producer.produce.call_args.args, (config.TOPIC,))
        self.assertEqual(self.producer.produce.call_args.kwargs["key"], "CASE-42")

    def test_invalid_event_is_never_published(self):
        response = self.client.post("/events", json={**self.payload, "version": 0})
        self.assertEqual(response.status_code, 422)
        self.producer.produce.assert_not_called()

    def test_producer_buffer_full_does_not_accept_event(self):
        self.producer.produce.side_effect = BufferError
        self.assertEqual(self.client.post("/events", json=self.payload).status_code, 503)

    def test_failed_delivery_does_not_accept_event(self):
        def enqueue(*args, on_delivery, **kwargs):
            self.producer.poll.side_effect = lambda _timeout: on_delivery("unavailable", None)

        self.producer.produce.side_effect = enqueue
        self.assertEqual(self.client.post("/events", json=self.payload).status_code, 503)

    def test_missing_redis_is_not_reported_as_an_empty_queue(self):
        self.view.queue.side_effect = ConnectionError("unavailable")
        self.view.progress.side_effect = ConnectionError("unavailable")
        self.assertEqual(self.client.get("/queues/general").status_code, 503)
        self.assertEqual(self.client.get("/progress").status_code, 503)
