"""Проверка управления retry/commit с подменой внешних сервисов.
Запуск: python -m unittest discover -s tests -v
Реальные Kafka/PostgreSQL проверяются отдельно в Docker.
"""
import importlib.util
import os
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import Mock, MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'worker'))
# Для локального unit-теста без установки драйверов достаточно заглушек.
# Если драйверы установлены, импортируются настоящие модули.
if importlib.util.find_spec('psycopg') is None:
    fake = types.ModuleType('psycopg')
    fake.Error = type('Error', (Exception,), {})
    fake.connect = Mock()
    rows = types.ModuleType('psycopg.rows')
    rows.dict_row = Mock()
    sys.modules['psycopg'] = fake
    sys.modules['psycopg.rows'] = rows
if importlib.util.find_spec('confluent_kafka') is None:
    fake = types.ModuleType('confluent_kafka')
    fake.Consumer = Mock()
    fake.KafkaException = type('KafkaException', (Exception,), {})
    sys.modules['confluent_kafka'] = fake

import worker


class RetryTests(unittest.TestCase):
    def setUp(self):
        self.msg = Mock()
        self.msg.topic.return_value = 'bank.public.accounts'
        self.msg.partition.return_value = 0
        self.msg.offset.return_value = 5
        self.msg.error.return_value = None
        self.consumer = Mock()
        self.consumer.commit.return_value = [types.SimpleNamespace(
            topic='bank.public.accounts', partition=0, offset=6, error=None)]
        self.connection = MagicMock()
        self.env = patch.dict(os.environ, {'HISTORY_DSN': 'test',
            'KAFKA_TOPIC': 'bank.public.accounts', 'KAFKA_BOOTSTRAP': 'test'})
        self.env.start()
        self.addCleanup(self.env.stop)
        self.connect = patch.object(worker.psycopg, 'connect', return_value=self.connection)
        self.connect = self.connect.start()
        self.addCleanup(patch.stopall)
        self.sleep = patch.object(worker.time, 'sleep').start()
        self.apply = patch.object(worker, 'apply_message').start()

    def test_retry_same_message_before_commit(self):
        timeline = []
        def write(conn, msg):
            timeline.append(('write', msg.offset()))
            if len(timeline) == 1:
                raise worker.psycopg.Error('simulated database failure')
            return 'new_version'
        self.apply.side_effect = write
        self.consumer.commit.side_effect = lambda **kw: (
            timeline.append(('commit', kw['message'].offset())) or
            [types.SimpleNamespace(topic='bank.public.accounts', partition=0, offset=6, error=None)])
        self.assertEqual(worker.process_message(self.consumer, self.msg), 'new_version')
        self.assertEqual(timeline, [('write', 5), ('write', 5), ('commit', 5)])
        self.assertEqual(self.connect.call_count, 2)
        self.sleep.assert_called_once_with(3)

    def test_failed_connect_retries(self):
        self.connect.side_effect = [worker.psycopg.Error('offline'), self.connection]
        self.apply.return_value = 'new_version'
        worker.process_message(self.consumer, self.msg)
        self.assertEqual(self.connect.call_count, 2)
        self.apply.assert_called_once()
        self.consumer.commit.assert_called_once_with(message=self.msg, asynchronous=False)

    def test_exhaustion_stops_main_without_next_poll(self):
        self.apply.side_effect = worker.psycopg.Error('offline')
        self.consumer.poll.return_value = self.msg
        with patch.object(worker, 'Consumer', return_value=self.consumer):
            with self.assertRaises(worker.psycopg.Error):
                worker.main()
        self.assertEqual(self.apply.call_count, worker.MAX_ATTEMPTS)
        self.consumer.poll.assert_called_once()
        self.consumer.commit.assert_not_called()
        self.consumer.close.assert_called_once()

    def test_commit_exception_stops_main(self):
        self.apply.return_value = 'new_version'
        self.consumer.poll.return_value = self.msg
        self.consumer.commit.side_effect = worker.KafkaException('commit failed')
        with patch.object(worker, 'Consumer', return_value=self.consumer):
            with self.assertRaises(worker.KafkaException):
                worker.main()
        self.consumer.poll.assert_called_once()
        self.consumer.close.assert_called_once()

    def test_partition_commit_error_is_not_success(self):
        self.apply.return_value = 'new_version'
        self.consumer.commit.return_value = [types.SimpleNamespace(error='error')]
        with self.assertRaises(RuntimeError):
            worker.process_message(self.consumer, self.msg)

    def test_duplicate_can_be_committed(self):
        self.apply.return_value = 'duplicate'
        self.assertEqual(worker.process_message(self.consumer, self.msg), 'duplicate')
        self.consumer.commit.assert_called_once_with(message=self.msg, asynchronous=False)

    def test_unexpected_error_is_not_skipped(self):
        self.apply.side_effect = ValueError('bad message')
        with self.assertRaises(ValueError):
            worker.process_message(self.consumer, self.msg)
        self.consumer.commit.assert_not_called()


if __name__ == '__main__':
    unittest.main()
