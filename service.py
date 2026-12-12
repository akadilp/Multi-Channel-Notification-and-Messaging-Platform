from __future__ import annotations

from abc import ABC, abstractmethod
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
import logging
import time
from typing import Callable

from channels import ChannelConfig, NotificationChannel, NotificationChannelFactory
from models import ChannelType, DeliveryResult, Notification, Priority

logger = logging.getLogger("notification_platform")

DeliverFn = Callable[[Notification], DeliveryResult]


class DeliveryStrategy(ABC):
    @property
    @abstractmethod
    def name(self) -> str:
        pass

    @abstractmethod
    def deliver(
        self, notification: Notification, deliver_fn: DeliverFn
    ) -> DeliveryResult | None:
        pass


class ImmediateStrategy(DeliveryStrategy):
    @property
    def name(self) -> str:
        return "immediate"

    def deliver(
        self, notification: Notification, deliver_fn: DeliverFn
    ) -> DeliveryResult | None:
        return deliver_fn(notification)


class ScheduledStrategy(DeliveryStrategy):
    def __init__(
        self,
        default_delay_seconds: float = 0.05,
        defer_to_queue: bool = False,
    ) -> None:
        self.default_delay_seconds = default_delay_seconds
        self.defer_to_queue = defer_to_queue
        self._scheduled_queue: list[tuple[float, Notification]] = []

    @property
    def name(self) -> str:
        return "scheduled"

    @property
    def pending_count(self) -> int:
        return len(self._scheduled_queue)

    def deliver(
        self, notification: Notification, deliver_fn: DeliverFn
    ) -> DeliveryResult | None:
        delay = (
            notification.scheduled_delay_seconds
            if notification.scheduled_delay_seconds > 0
            else self.default_delay_seconds
        )
        if self.defer_to_queue:
            due_at = time.monotonic() + delay
            self._scheduled_queue.append((due_at, notification))
            return None

        if delay > 0:
            time.sleep(delay)
        return deliver_fn(notification)

    def process_due(self, deliver_fn: DeliverFn) -> list[DeliveryResult]:
        now = time.monotonic()
        due_items: list[Notification] = []
        remaining: list[tuple[float, Notification]] = []

        for due_at, notif in self._scheduled_queue:
            if due_at <= now:
                due_items.append(notif)
            else:
                remaining.append((due_at, notif))

        self._scheduled_queue = remaining
        return [deliver_fn(notif) for notif in due_items]


class BatchStrategy(DeliveryStrategy):
    def __init__(self, batch_size: int = 3) -> None:
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        self.batch_size = batch_size
        self._buffer: list[Notification] = []

    @property
    def name(self) -> str:
        return "batch"

    @property
    def buffered_count(self) -> int:
        return len(self._buffer)

    def deliver(
        self, notification: Notification, deliver_fn: DeliverFn
    ) -> DeliveryResult | None:
        self._buffer.append(notification)
        if len(self._buffer) >= self.batch_size:
            results = self.flush(deliver_fn)
            return results[-1] if results else None
        return None

    def flush(self, deliver_fn: DeliverFn) -> list[DeliveryResult]:
        if not self._buffer:
            return []

        grouped: dict[tuple[ChannelType, str], list[Notification]] = defaultdict(list)
        for item in self._buffer:
            grouped[(item.channel, item.recipient)].append(item)

        self._buffer.clear()
        results: list[DeliveryResult] = []

        for (channel, recipient), items in grouped.items():
            if len(items) == 1:
                results.append(deliver_fn(items[0]))
            else:
                digest_lines = [
                    f"- [{n.subject or 'Notice'}] {n.body}" for n in items
                ]
                digest = Notification(
                    recipient=recipient,
                    channel=channel,
                    subject=f"Digest ({len(items)} notifications)",
                    body="\n".join(digest_lines),
                    priority=items[0].priority,
                    fallback_channels=items[0].fallback_channels,
                )
                results.append(deliver_fn(digest))

        return results


@dataclass(frozen=True)
class NotificationEvent:
    notification_id: str
    channel: ChannelType
    recipient: str
    state_name: str
    detail: str = ""
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    @classmethod
    def from_notification(
        cls, notification: Notification, detail: str = ""
    ) -> NotificationEvent:
        return cls(
            notification_id=notification.id,
            channel=notification.channel,
            recipient=notification.recipient,
            state_name=notification.state_name,
            detail=detail or (notification.last_error or ""),
        )


class NotificationObserver(ABC):
    @abstractmethod
    def update(self, event: NotificationEvent) -> None:
        pass


class MetricsLoggerObserver(NotificationObserver):
    def __init__(self) -> None:
        self.state_counts: Counter[str] = Counter()
        self.channel_sent_counts: Counter[str] = Counter()
        self.events: list[NotificationEvent] = []

    def update(self, event: NotificationEvent) -> None:
        self.events.append(event)
        self.state_counts[event.state_name] += 1
        if event.state_name == "SENT":
            self.channel_sent_counts[event.channel.value] += 1

    def summary(self) -> dict[str, object]:
        return {
            "total_events": len(self.events),
            "by_state": dict(self.state_counts),
            "sent_by_channel": dict(self.channel_sent_counts),
        }


class FailureAlertObserver(NotificationObserver):
    def __init__(self) -> None:
        self.alerts: list[str] = []

    def update(self, event: NotificationEvent) -> None:
        if event.state_name in ("FAILED", "DEAD_LETTER"):
            alert_msg = (
                f"[ALERT:{event.state_name}] Notification {event.notification_id} "
                f"(channel={event.channel.value}, to={event.recipient}): {event.detail}"
            )
            self.alerts.append(alert_msg)
            logger.error(alert_msg)


DEFAULT_FALLBACK_MAP: dict[ChannelType, list[ChannelType]] = {
    ChannelType.PUSH: [ChannelType.SMS, ChannelType.EMAIL],
    ChannelType.TELEGRAM: [ChannelType.SMS, ChannelType.EMAIL],
    ChannelType.SMS: [ChannelType.EMAIL],
    ChannelType.EMAIL: [],
}


class NotificationService:
    def __init__(
        self,
        channels: dict[ChannelType, NotificationChannel] | None = None,
        factory: NotificationChannelFactory | None = None,
        channel_configs: dict[ChannelType, ChannelConfig] | None = None,
        default_fallbacks: dict[ChannelType, list[ChannelType]] | None = None,
        immediate_strategy: ImmediateStrategy | None = None,
        scheduled_strategy: ScheduledStrategy | None = None,
        batch_strategy: BatchStrategy | None = None,
    ) -> None:
        if channels is not None:
            self._channels = dict(channels)
        else:
            ch_factory = factory or NotificationChannelFactory()
            self._channels = ch_factory.create_all_channels(channel_configs)

        self._default_fallbacks = (
            dict(default_fallbacks)
            if default_fallbacks is not None
            else dict(DEFAULT_FALLBACK_MAP)
        )
        self._immediate_strategy = immediate_strategy or ImmediateStrategy()
        self._scheduled_strategy = scheduled_strategy or ScheduledStrategy()
        self._batch_strategy = batch_strategy or BatchStrategy(batch_size=3)

        self._observers: list[NotificationObserver] = []
        self._dead_letter_queue: list[Notification] = []
        self._delivered_log: list[Notification] = []

    @property
    def dead_letter_queue(self) -> list[Notification]:
        return list(self._dead_letter_queue)

    @property
    def delivered_notifications(self) -> list[Notification]:
        return list(self._delivered_log)

    @property
    def batch_strategy(self) -> BatchStrategy:
        return self._batch_strategy

    @property
    def scheduled_strategy(self) -> ScheduledStrategy:
        return self._scheduled_strategy

    def subscribe(self, observer: NotificationObserver) -> None:
        if observer not in self._observers:
            self._observers.append(observer)

    def unsubscribe(self, observer: NotificationObserver) -> None:
        if observer in self._observers:
            self._observers.remove(observer)

    def _notify_observers(self, notification: Notification, detail: str = "") -> None:
        event = NotificationEvent.from_notification(notification, detail=detail)
        for observer in self._observers:
            observer.update(event)

    def select_strategy(self, notification: Notification) -> DeliveryStrategy:
        if notification.scheduled_delay_seconds > 0:
            return self._scheduled_strategy
        if notification.priority == Priority.LOW:
            return self._batch_strategy
        return self._immediate_strategy

    def send(
        self,
        notification: Notification,
        strategy: DeliveryStrategy | None = None,
    ) -> DeliveryResult | None:
        chosen_strategy = strategy or self.select_strategy(notification)
        return chosen_strategy.deliver(notification, self._deliver_with_fallback)

    def flush_batches(self) -> list[DeliveryResult]:
        return self._batch_strategy.flush(self._deliver_with_fallback)

    def process_scheduled(self) -> list[DeliveryResult]:
        return self._scheduled_strategy.process_due(self._deliver_with_fallback)

    def _deliver_with_fallback(self, notification: Notification) -> DeliveryResult:
        candidates = self._build_channel_chain(notification)
        fallback_recipients = notification.metadata.get("fallback_recipients", {})

        original_channel = notification.channel
        original_recipient = notification.recipient
        last_result: DeliveryResult | None = None

        for idx, ch_type in enumerate(candidates):
            channel = self._channels.get(ch_type)
            if channel is None:
                last_result = DeliveryResult(
                    success=False,
                    channel=ch_type,
                    provider_name="Unconfigured",
                    error=f"No channel registered for {ch_type.value}.",
                )
                continue

            if ch_type != original_channel:
                alt_recipient = None
                if isinstance(fallback_recipients, dict):
                    alt_recipient = fallback_recipients.get(
                        ch_type
                    ) or fallback_recipients.get(ch_type.value)
                notification.recipient = (
                    str(alt_recipient) if alt_recipient else original_recipient
                )
                notification.channel = ch_type

            result = channel.send(notification)
            if result.success:
                notification.mark_sent(
                    f"Delivered via {ch_type.value} (msg_id={result.message_id})"
                )
                self._delivered_log.append(notification)
                self._notify_observers(
                    notification,
                    detail=f"Sent via {ch_type.value} ({result.message_id})",
                )
                return result

            last_result = result
            error_msg = result.error or "Unknown delivery failure"
            notification.mark_failed(f"{ch_type.value} failed: {error_msg}")
            self._notify_observers(notification, detail=error_msg)

            has_more_fallbacks = idx < len(candidates) - 1
            if has_more_fallbacks:
                next_ch = candidates[idx + 1]
                notification.mark_retrying(
                    f"Falling back from {ch_type.value} to {next_ch.value}"
                )
                self._notify_observers(
                    notification,
                    detail=f"Fallback routing to {next_ch.value}",
                )

        notification.channel = original_channel
        notification.recipient = original_recipient
        final_error = last_result.error if last_result else "No channels available"
        notification.move_to_dlq(
            f"Exhausted primary and fallback channels: {final_error}"
        )
        self._dead_letter_queue.append(notification)
        self._notify_observers(notification, detail=f"Moved to DLQ: {final_error}")

        return last_result or DeliveryResult(
            success=False,
            channel=original_channel,
            provider_name="None",
            error=final_error,
        )

    def _build_channel_chain(self, notification: Notification) -> list[ChannelType]:
        fallbacks = (
            notification.fallback_channels
            if notification.fallback_channels
            else self._default_fallbacks.get(notification.channel, [])
        )
        chain: list[ChannelType] = [notification.channel]
        for ch in fallbacks:
            if ch not in chain:
                chain.append(ch)
        return chain
