"""Unit test verifying AI worker calls commit_message on valid and malformed Kafka messages."""

from types import SimpleNamespace

from voiceguard.messaging.ai_worker import run_ai_worker_loop


class _FakeConsumer:
    def __init__(self, messages: list[object]) -> None:
        self._messages = list(messages)
        self.committed: list[object] = []
        self.closed = False

    def poll_message(self, timeout_seconds: float = 0.5):
        if self._messages:
            return self._messages.pop(0)
        return None

    def commit_message(self, msg: object) -> None:
        self.committed.append(msg)

    def close(self) -> None:
        self.closed = True


class _FakeProducer:
    def publish(self, topic: str, key: str, value: dict) -> None:
        return None


def test_ai_worker_uses_commit_message_on_non_dict_and_error_messages(
    session_factory, settings
) -> None:
    bad_msg = SimpleNamespace(value="not-a-dict")
    err_msg = SimpleNamespace(value={"ai_task_id": "nonexistent-task-id"})
    consumer = _FakeConsumer([bad_msg, err_msg])

    run_ai_worker_loop(
        session_factory=session_factory,
        producer=_FakeProducer(),
        settings=settings,
        consumer=consumer,
        max_iterations=2,
    )

    assert consumer.committed == [bad_msg, err_msg]
    assert consumer.closed is True
