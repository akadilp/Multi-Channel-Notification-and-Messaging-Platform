from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any
import uuid


class ChannelType(Enum):
    EMAIL = "email"
    SMS = "sms"
    PUSH = "push"
    TELEGRAM = "telegram"


class Priority(Enum):
    LOW = "low"
    NORMAL = "normal"
    HIGH = "high"
    URGENT = "urgent"


@dataclass(frozen=True)
class DeliveryResult:
    success: bool
    channel: ChannelType
    provider_name: str
    message_id: str | None = None
    error: str | None = None
    latency_ms: float = 0.0
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class InvalidStateTransitionError(RuntimeError):
    pass


class NotificationState(ABC):
    @property
    @abstractmethod
    def name(self) -> str:
        pass

    def mark_retrying(self, notification: Notification, reason: str = "") -> None:
        raise InvalidStateTransitionError(
            f"Cannot transition from {self.name} to RETRYING."
        )

    def mark_sent(self, notification: Notification, detail: str = "") -> None:
        raise InvalidStateTransitionError(
            f"Cannot transition from {self.name} to SENT."
        )

    def mark_failed(self, notification: Notification, reason: str = "") -> None:
        raise InvalidStateTransitionError(
            f"Cannot transition from {self.name} to FAILED."
        )

    def move_to_dlq(self, notification: Notification, reason: str = "") -> None:
        raise InvalidStateTransitionError(
            f"Cannot transition from {self.name} to DEAD_LETTER."
        )


class PendingState(NotificationState):
    @property
    def name(self) -> str:
        return "PENDING"

    def mark_retrying(self, notification: Notification, reason: str = "") -> None:
        notification.set_state(RetryingState(), reason)

    def mark_sent(self, notification: Notification, detail: str = "") -> None:
        notification.set_state(SentState(), detail)

    def mark_failed(self, notification: Notification, reason: str = "") -> None:
        notification.set_state(FailedState(), reason)


class RetryingState(NotificationState):
    @property
    def name(self) -> str:
        return "RETRYING"

    def mark_retrying(self, notification: Notification, reason: str = "") -> None:
        notification.set_state(RetryingState(), reason)

    def mark_sent(self, notification: Notification, detail: str = "") -> None:
        notification.set_state(SentState(), detail)

    def mark_failed(self, notification: Notification, reason: str = "") -> None:
        notification.set_state(FailedState(), reason)


class FailedState(NotificationState):
    @property
    def name(self) -> str:
        return "FAILED"

    def mark_retrying(self, notification: Notification, reason: str = "") -> None:
        notification.set_state(RetryingState(), reason)

    def move_to_dlq(self, notification: Notification, reason: str = "") -> None:
        notification.set_state(DeadLetterState(), reason)


class SentState(NotificationState):
    @property
    def name(self) -> str:
        return "SENT"


class DeadLetterState(NotificationState):
    @property
    def name(self) -> str:
        return "DEAD_LETTER"


class Notification:
    def __init__(
        self,
        recipient: str,
        channel: ChannelType,
        body: str,
        subject: str = "",
        priority: Priority = Priority.NORMAL,
        metadata: dict[str, Any] | None = None,
        attachments: list[str] | None = None,
        fallback_channels: list[ChannelType] | None = None,
        scheduled_delay_seconds: float = 0.0,
        notification_id: str | None = None,
    ) -> None:
        self.id: str = notification_id or uuid.uuid4().hex[:8]
        self.recipient: str = recipient
        self.channel: ChannelType = channel
        self.subject: str = subject
        self.body: str = body
        self.priority: Priority = priority
        self.metadata: dict[str, Any] = dict(metadata) if metadata else {}
        self.attachments: list[str] = list(attachments) if attachments else []
        self.fallback_channels: list[ChannelType] = (
            list(fallback_channels) if fallback_channels else []
        )
        self.scheduled_delay_seconds: float = scheduled_delay_seconds
        self.created_at: datetime = datetime.now(timezone.utc)

        self._state: NotificationState = PendingState()
        self._attempt_count: int = 0
        self._history: list[str] = [f"Created in state {self._state.name}"]
        self._last_error: str | None = None

    @property
    def state(self) -> NotificationState:
        return self._state

    @property
    def state_name(self) -> str:
        return self._state.name

    @property
    def attempt_count(self) -> int:
        return self._attempt_count

    @property
    def history(self) -> list[str]:
        return list(self._history)

    @property
    def last_error(self) -> str | None:
        return self._last_error

    def increment_attempts(self) -> int:
        self._attempt_count += 1
        return self._attempt_count

    def set_state(self, new_state: NotificationState, reason: str = "") -> None:
        old_name = self._state.name
        self._state = new_state
        detail = f" ({reason})" if reason else ""
        self._history.append(f"{old_name} -> {new_state.name}{detail}")
        if reason:
            self._last_error = reason

    def mark_retrying(self, reason: str = "") -> None:
        self._state.mark_retrying(self, reason)

    def mark_sent(self, detail: str = "") -> None:
        self._state.mark_sent(self, detail)

    def mark_failed(self, reason: str = "") -> None:
        self._state.mark_failed(self, reason)

    def move_to_dlq(self, reason: str = "") -> None:
        self._state.move_to_dlq(self, reason)

    def __repr__(self) -> str:
        return (
            f"Notification(id={self.id!r}, channel={self.channel.value}, "
            f"recipient={self.recipient!r}, state={self.state_name})"
        )


class NotificationValidationError(ValueError):
    pass


class NotificationBuilder:
    def __init__(self) -> None:
        self.reset()

    def reset(self) -> NotificationBuilder:
        self._recipient: str | None = None
        self._channel: ChannelType | None = None
        self._subject: str = ""
        self._body: str | None = None
        self._priority: Priority = Priority.NORMAL
        self._metadata: dict[str, Any] = {}
        self._attachments: list[str] = []
        self._fallback_channels: list[ChannelType] = []
        self._scheduled_delay_seconds: float = 0.0
        return self

    def set_recipient(self, recipient: str) -> NotificationBuilder:
        self._recipient = recipient.strip()
        return self

    def set_channel(self, channel: ChannelType) -> NotificationBuilder:
        self._channel = channel
        return self

    def set_subject(self, subject: str) -> NotificationBuilder:
        self._subject = subject.strip()
        return self

    def set_body(self, body: str) -> NotificationBuilder:
        self._body = body.strip()
        return self

    def set_priority(self, priority: Priority) -> NotificationBuilder:
        self._priority = priority
        return self

    def add_metadata(self, key: str, value: Any) -> NotificationBuilder:
        self._metadata[key] = value
        return self

    def add_attachment(self, file_path: str) -> NotificationBuilder:
        if file_path.strip():
            self._attachments.append(file_path.strip())
        return self

    def set_fallback_channels(self, channels: list[ChannelType]) -> NotificationBuilder:
        self._fallback_channels = list(channels)
        return self

    def set_scheduled_delay(self, delay_seconds: float) -> NotificationBuilder:
        if delay_seconds < 0:
            raise NotificationValidationError("Scheduled delay cannot be negative.")
        self._scheduled_delay_seconds = delay_seconds
        return self

    def build(self) -> Notification:
        if not self._recipient:
            raise NotificationValidationError("Notification recipient is required.")
        if self._channel is None:
            raise NotificationValidationError("Notification channel is required.")
        if not self._body:
            raise NotificationValidationError("Notification body cannot be empty.")

        if self._channel == ChannelType.EMAIL and "@" not in self._recipient:
            raise NotificationValidationError(
                f"Email channel requires a valid '@' address, got {self._recipient!r}."
            )

        if self._attachments and self._channel != ChannelType.EMAIL:
            self._metadata.setdefault("ignored_attachments", len(self._attachments))

        notification = Notification(
            recipient=self._recipient,
            channel=self._channel,
            body=self._body,
            subject=self._subject,
            priority=self._priority,
            metadata=self._metadata,
            attachments=self._attachments,
            fallback_channels=self._fallback_channels,
            scheduled_delay_seconds=self._scheduled_delay_seconds,
        )
        self.reset()
        return notification
