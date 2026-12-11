import json
import logging
import threading
from os import getenv

from .exchange_params import ExchangeParams
from .metrics import PUBLISHED_AT_HEADER, instrument_consumer
from .queue_params import QueueParams

from amqpstorm import UriConnection, AMQPChannelError, AMQPConnectionError
from datetime import datetime
from functools import wraps
from hashlib import sha256
from retry.api import retry_call
from time import sleep, time
from typing import Union, List
from apscheduler.schedulers.background import BackgroundScheduler


class RabbitMQ:
    def __init__(
            self,
            app=None,
            queue_prefix=None,
            body_parser=None,
            msg_parser=None,
            queue_params=None,
            development=None,
            on_message_error_callback=None,
            middlewares=None,
            exchange_params=None,
            *,
            default_send_properties=None,
            mq_url=None,
            mq_exchange=None,
            logger=None
    ):
        # Set before init_app, which can already start consumers. Once True nothing reconnects or (re)starts consuming.
        self._stopping = False
        self.mq_url = mq_url
        self.mq_exchange = mq_exchange
        self.logger = logger
        self.body_parser = body_parser
        self.msg_parser = msg_parser
        self.exchange_params = exchange_params or ExchangeParams()
        self.queue_params = queue_params or QueueParams()
        if app is not None:
            self.init_app(
                app,
                body_parser=body_parser,
                msg_parser=msg_parser,
            )
        self.connection = None
        self.channel = None
        self.json_encoder = None
        self.development = development if development is not None else False
        self.last_message_consumed_at = 0
        self.scheduler = BackgroundScheduler()
        self._reconnect_lock = threading.Lock()
        self._publish_lock = threading.Lock()
        self._consumer_channels_lock = threading.Lock()
        self._consumer_channels = []
        self._consumer_threads = set()
        self._exchange_declared = set()

    def init_app(
            self,
            app,
            queue_prefix=None,
            body_parser=None,
            msg_parser=None,
            development=None,
            on_message_error_callback=None,
            middlewares=None,
            json_encoder=None
    ):
        self.mq_url = app.config.get("MQ_URL") or getenv("MQ_URL")
        self.mq_exchange = app.config.get("MQ_EXCHANGE") or getenv("MQ_EXCHANGE")
        self.logger = app.logger
        self.body_parser = body_parser
        self.msg_parser = msg_parser
        self.json_encoder = json_encoder
        self.start()

    def start(self):
        if int(getenv("AMQP_STORM_APSCHEDULER", 1))== 1:
            if int(getenv("FILTER_LOGS", 1)) == 1:
                # some logs are useless, but we don't want to fully block a log level
                class LogFilterAPScheduler(logging.Filter):
                    def filter(self, record):
                        message = record.getMessage()
                        return (
                            "amqp_consumer_job_" not in message
                            and "_validate_channel_connection" not in message
                            and "_locked_channel_validation" not in message
                        )
                logging.getLogger("apscheduler.scheduler").addFilter(LogFilterAPScheduler())
                logging.getLogger("apscheduler.executors.default").addFilter(LogFilterAPScheduler())
                class LogFilterAmqpStorm(logging.Filter):
                    def filter(self, record):
                        message = record.getMessage()
                        # this logs a warning but also a stacktrace about connection error, we already have logs for that,
                        # no need to log it again with a stacktrace
                        return "Stopping inbound thread due to" not in message
                logging.getLogger("amqpstorm.io").addFilter(LogFilterAmqpStorm())
            self.scheduler.start()
            self._validate_channel_connection()
            self.scheduler.add_job(self._locked_channel_validation, "interval", seconds=5, max_instances=1)
        else:
            if not getenv("WERKZEUG_RUN_MAIN"):
                self._validate_channel_connection()

    def check_health(self, check_consumers=True):
        if not self.connection or not self.connection.is_open:
            return False, "Connection not open"
        if check_consumers:
            with self._consumer_channels_lock:
                self._consumer_channels = [
                    ch for ch in self._consumer_channels
                    if ch and not ch.is_closed
                ]
                active = [ch for ch in self._consumer_channels if ch.consumer_tags]
            if not active:
                return False, "No consumers available"
        return True, "Connection open"

    def get_connection(self):
        return self.connection

    def _close_connection(self):
        """Safely close the existing connection and all channels."""
        with self._consumer_channels_lock:
            for ch in self._consumer_channels:
                try:
                    if ch and not ch.is_closed:
                        ch.close()
                except Exception:
                    pass
            self._consumer_channels.clear()
        try:
            if self.channel and not self.channel.is_closed:
                self.channel.close()
        except Exception:
            pass
        self.channel = None
        try:
            if self.connection and not self.connection.is_closed:
                self.connection.close()
        except Exception:
            pass
        self.connection = None
        self._exchange_declared.clear()

    def _locked_channel_validation(self):
        """Validate the connection while holding the publish lock, so the
        periodic reconnect never closes a connection a publish is using."""
        with self._publish_lock:
            self._validate_channel_connection()

    def _validate_channel_connection(self):
        if self._stopping:
            return
        if not self._reconnect_lock.acquire(blocking=False):
            return
        try:
            max_consumer_idle_time = int(getenv("MQ_MAX_CONSUMER_IDLE_TIME", 300))
            consumed_seconds_ago = (time() - self.last_message_consumed_at)
            needs_reconnect = (
                not self.connection
                or self.connection.is_closed
                or self.last_message_consumed_at == -1
                or (self.last_message_consumed_at != 0
                    and consumed_seconds_ago > max_consumer_idle_time)
            )
            if needs_reconnect:
                try:
                    reason = (
                        "no connection" if not self.connection
                        else "connection closed" if self.connection.is_closed
                        else f"consumers idle for {int(consumed_seconds_ago)}s"
                    )
                    self._close_connection()
                    self.connection = UriConnection(self.mq_url)
                    self.channel = self.connection.channel()
                    self.channel.confirm_deliveries()
                    self.last_message_consumed_at = 0
                    self.logger.info(f"Renewed rabbit connection ({reason})")
                except Exception as ex:
                    self.logger.error(
                        f"An error occurred while renewing rabbit connection: {str(ex)}"
                    )
            elif self.channel is None or self.channel.is_closed:
                try:
                    self.channel = self.connection.channel()
                    self.channel.confirm_deliveries()
                except Exception as ex:
                    self.logger.error(
                        f"An error occurred while renewing rabbit channel: {str(ex)}"
                    )
        finally:
            self._reconnect_lock.release()

    def _declare_exchange(self, channel, exchange, exchange_type):
        """Declare exchange on channel, skipping if already declared on this connection."""
        if exchange not in self._exchange_declared:
            channel.exchange.declare(
                exchange=exchange,
                exchange_type=exchange_type,
                passive=self.exchange_params.passive,
                durable=self.exchange_params.durable,
                auto_delete=self.exchange_params.auto_delete,
            )
            self._exchange_declared.add(exchange)

    def send(
            self,
            body,
            routing_key: str,
            exchange_type: str = "topic",
            retries: int = 5,
            message_version: str = "v1.0.0",
            debug_exchange: bool = False,
            exchange_name: str = None,
            **properties,
    ):
        exchange_name = self.mq_exchange if exchange_name is None else exchange_name
        exchange = (
            f"{exchange_name}-development" if self.development else exchange_name
        )
        resolved_exchange = f"{exchange}-debug" if debug_exchange else exchange
        with self._publish_lock:
            retry_call(
                self._publish_to_channel,
                (body, routing_key, message_version, resolved_exchange, exchange_type),
                properties,
                exceptions=(AMQPConnectionError, AMQPChannelError, AssertionError),
                tries=retries,
                delay=5,
                jitter=(5, 15),
            )

    def _publish_to_channel(
            self,
            body,
            routing_key: str,
            message_version: str,
            resolved_exchange: str,
            exchange_type: str = "topic",
            **properties,
    ):
        encoded_body = json.dumps(body, cls=self.json_encoder).encode("utf-8")
        if "message_id" not in properties:
            properties["message_id"] = sha256(encoded_body).hexdigest()
        if "timestamp" not in properties:
            properties["timestamp"] = int(datetime.now().timestamp())

        if "headers" not in properties:
            properties["headers"] = {}
        properties["headers"]["x-message-version"] = message_version
        # Publication time for the consumer side message_processing_* metrics.
        # setdefault keeps the original time when retry_call republishes.
        properties["headers"].setdefault(PUBLISHED_AT_HEADER, time())
        self._validate_channel_connection()
        # A downed broker leaves self.channel as None; raise a retryable error
        # instead of dereferencing None (which surfaced as AttributeError and
        # skipped retry_call entirely).
        if self.channel is None:
            raise AMQPConnectionError("No channel available to publish to")
        self._declare_exchange(self.channel, resolved_exchange, exchange_type)
        confirmed = self.channel.basic.publish(
            exchange=resolved_exchange,
            routing_key=routing_key,
            body=encoded_body,
            properties=properties,
        )
        # In confirm mode publish returns a bool; False means the broker did
        # not confirm the message, so raise a retryable error instead of
        # silently losing it.
        if confirmed is False:
            raise AssertionError(
                f"Publish of message with routing key {routing_key} "
                "was not confirmed by the broker"
            )

    @staticmethod
    def __create_wrapper_function(routing_key, f):
        def wrapper_function(message):
            f(
                routing_key=routing_key,
                body=message.json(),
                message_id=message.message_id,
            )

        return wrapper_function

    def queue(
            self,
            routing_key: Union[str, List[str]],
            exchange_type: str = "topic",
            auto_ack: bool = None,
            dead_letter_exchange: bool = False,
            props_needed: List[str] | None = None,
            exchange_name: str = None,
            max_retries: int = 5,
            retry_delay: int = 5,
            queue_arguments: dict = None,
            prefetch_count: int = 1,
            queue_name: str = None,
            full_message_object: bool = False,
            passive_queue: bool = None
    ):
        if queue_arguments is None:
            queue_arguments = {"x-queue-type": "quorum"}

        def decorator(f):
            queue = f.__name__.replace("_", getenv("MQ_DELIMITER", ".")) if queue_name is None else queue_name

            enabled_queues = None if getenv("MQ_QUEUES") is None else getenv("MQ_QUEUES").split(",")

            if enabled_queues is None or queue in enabled_queues:
                @wraps(f)
                def new_consumer():
                    if self._stopping:
                        return
                    with self._consumer_channels_lock:
                        self._consumer_threads.add(threading.current_thread())
                    try:
                        _consume_loop()
                    finally:
                        with self._consumer_channels_lock:
                            self._consumer_threads.discard(threading.current_thread())

                def _consume_loop():
                    backoff = 1
                    max_backoff = int(getenv("MQ_MAX_CONSUMER_BACKOFF", 60))
                    while not self._stopping:
                        consumer_channel = None
                        try:
                            self._locked_channel_validation()
                            if not self.connection or self.connection.is_closed:
                                raise AMQPConnectionError("No connection available")
                            consumer_channel = self.connection.channel()
                            with self._consumer_channels_lock:
                                self._consumer_channels.append(consumer_channel)
                            consumer_channel.exchange.declare(
                                exchange=exchange_name if exchange_name else self.mq_exchange,
                                exchange_type=exchange_type,
                                durable=self.exchange_params.durable,
                                passive=self.exchange_params.passive,
                                auto_delete=self.exchange_params.auto_delete,
                            )
                            consumer_channel.queue.declare(
                                queue=queue,
                                durable=self.queue_params.durable,
                                passive=self.queue_params.passive if passive_queue is None else passive_queue,
                                auto_delete=self.queue_params.auto_delete,
                                arguments=queue_arguments,
                            )
                            consumer_channel.basic.qos(prefetch_count=prefetch_count)
                            no_ack = self.queue_params.no_ack if auto_ack is None else auto_ack
                            cb_function = f if full_message_object else self.__create_wrapper_function(routing_key, f)
                            consumer_channel.basic.consume(
                                instrument_consumer(cb_function, queue=queue, auto_ack=no_ack),
                                queue=queue,
                                no_ack=no_ack
                            )

                            keys = [routing_key] if isinstance(routing_key, str) else routing_key
                            for key in keys:
                                consumer_channel.queue.bind(
                                    queue=queue,
                                    exchange=exchange_name if exchange_name else self.mq_exchange,
                                    routing_key=key,
                                )
                            self.logger.info(f"Start consuming queue {queue}")
                            backoff = 1
                            if self._stopping:
                                # stop() ran while this channel was being set up, it did not see it
                                consumer_channel.close()
                                break
                            consumer_channel.start_consuming()
                        except Exception as ex:
                            with self._consumer_channels_lock:
                                if consumer_channel in self._consumer_channels:
                                    self._consumer_channels.remove(consumer_channel)
                            if self._stopping:
                                return
                            if int(getenv("AMQP_STORM_APSCHEDULER", 1)) == 1:
                                self.logger.error(
                                    f"An error occurred while consuming queue {queue}: {str(ex)}, apscheduler will try to restart it every 5 seconds"
                                )
                                return
                            else:
                                self.logger.error(
                                    f"An error occurred while consuming queue {queue}: {str(ex)}, restarting consumer in {backoff}s"
                                )
                                sleep(backoff)
                                backoff = min(backoff * 2, max_backoff)

                if int(getenv("AMQP_STORM_APSCHEDULER", 1)) == 1:
                    self.scheduler.add_job(new_consumer, "interval", seconds=5, max_instances=1, name=f"amqp_consumer_job_{f.__name__}")
                else:
                    # Only run the consumer thread in the flask thread that gets reloaded during flask development mode.
                    # Use FORCE_AMQP_STORM_CONSUMER_THREAD=1 if not running in flask development mode, but not recommended,
                    # you should use AMQP_STORM_APSCHEDULER=1 instead.
                    if getenv("WERKZEUG_RUN_MAIN", None) or int(getenv("FORCE_AMQP_STORM_CONSUMER_THREAD", 0)) == 1:
                        thread = threading.Thread(target=new_consumer)
                        thread.daemon = True
                        thread.start()
            return f

        return decorator

    def stop(self, timeout: float = 10.0, close_connection: bool = True):
        """Stop consuming, wait for the consumers to finish their current message and close the connection.

        Safe to call from another thread, e.g. a gunicorn worker_exit hook. Without it the consumer
        jobs stay blocked in start_consuming and the interpreter waits for them forever at exit.

        Args:
            timeout: seconds to wait for the consumers to finish their current message.
            close_connection: False keeps the connection open, e.g. to publish a last batch, call close() after.
        """
        self._stopping = True
        # wait=False: the consumer jobs are still running, waiting for them here would block forever
        if self.scheduler.running:
            self.scheduler.shutdown(wait=False)
        with self._consumer_channels_lock:
            channels = list(self._consumer_channels)
            threads = list(self._consumer_threads)
        for ch in channels:
            try:
                if ch and not ch.is_closed:
                    ch.stop_consuming()
            except Exception as ex:
                if self.logger:
                    self.logger.warning(f"Stopping consumer channel failed: {ex}")
        deadline = time() + timeout
        for thread in threads:
            if thread is not threading.current_thread():
                thread.join(max(0.0, deadline - time()))
        if close_connection:
            self.close()

    def close(self):
        """Close the connection and all channels."""
        self._stopping = True
        self._close_connection()
