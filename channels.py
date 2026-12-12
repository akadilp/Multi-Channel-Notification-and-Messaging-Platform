from __future__ import annotations

from abc import ABC, abstractmethod
from collections import deque
from dataclasses import dataclass, field
import logging
import time
from typing import Callable

from models import ChannelType, DeliveryResult, Notification, Priority
from providers.mock_providers import (
    LegacySmsSdk,
    MockFirebaseClient,
    MockSmtpClient,
    ProviderOutageError,
    TelegramBotSdk,
)

logger = logging.getLogger("notification_platform")


class NotificationChannel(ABC):
    @property
    @abstractmethod
    def channel_type(self) -> ChannelType:
        pass

    @abstractmethod
    def send(self, notification: Notification) -> DeliveryResult:
        pass


class EmailChannel(NotificationChannel):
    def __init__(self, smtp_client: MockSmtpClient | None = None) -> None:
        self._client = smtp_client or MockSmtpClient()

    @property
    def channel_type(self) -> ChannelType:
        return ChannelType.EMAIL

    def send(self, notification: Notification) -> DeliveryResult:
        start = time.perf_counter()
        try:
            msg_id = self._client.send_mail(
                to_addr=notification.recipient,
                subject_line=notification.subject or "(No Subject)",
                content=notification.body,
                attachments=notification.attachments,
            )
            elapsed_ms = round((time.perf_counter() - start) * 1000, 2)
            return DeliveryResult(
                success=True,
                channel=self.channel_type,
                provider_name="MockSMTP",
                message_id=msg_id,
                latency_ms=elapsed_ms,
            )
        except (ProviderOutageError, ValueError) as exc:
            elapsed_ms = round((time.perf_counter() - start) * 1000, 2)
            return DeliveryResult(
                success=False,
                channel=self.channel_type,
                provider_name="MockSMTP",
                error=str(exc),
                latency_ms=elapsed_ms,
            )


class PushChannel(NotificationChannel):
    def __init__(self, firebase_client: MockFirebaseClient | None = None) -> None:
        self._client = firebase_client or MockFirebaseClient()

    @property
    def channel_type(self) -> ChannelType:
        return ChannelType.PUSH

    def send(self, notification: Notification) -> DeliveryResult:
        start = time.perf_counter()
        badge = int(notification.metadata.get("badge", 1))
        try:
            msg_id = self._client.push_to_device(
                device_token=notification.recipient,
                title=notification.subject or "New Alert",
                alert_body=notification.body,
                badge=badge,
            )
            elapsed_ms = round((time.perf_counter() - start) * 1000, 2)
            return DeliveryResult(
                success=True,
                channel=self.channel_type,
                provider_name="FirebasePush",
                message_id=msg_id,
                latency_ms=elapsed_ms,
            )
        except (ProviderOutageError, ValueError) as exc:
            elapsed_ms = round((time.perf_counter() - start) * 1000, 2)
            return DeliveryResult(
                success=False,
                channel=self.channel_type,
                provider_name="FirebasePush",
                error=str(exc),
                latency_ms=elapsed_ms,
            )


class LegacySmsAdapter(NotificationChannel):
    def __init__(self, legacy_sdk: LegacySmsSdk | None = None) -> None:
        self._sdk = legacy_sdk or LegacySmsSdk()

    @property
    def channel_type(self) -> ChannelType:
        return ChannelType.SMS

    def send(self, notification: Notification) -> DeliveryResult:
        start = time.perf_counter()
        is_urgent = notification.priority in (Priority.HIGH, Priority.URGENT)
        text_payload = (
            f"{notification.subject}: {notification.body}"
            if notification.subject
            else notification.body
        )
        try:
            response = self._sdk.transmit_text(
                phone_number=notification.recipient,
                text_payload=text_payload,
                urgent=is_urgent,
            )
            elapsed_ms = round((time.perf_counter() - start) * 1000, 2)
            ok = response.get("status_code") == 200
            return DeliveryResult(
                success=ok,
                channel=self.channel_type,
                provider_name="LegacySmsSDK",
                message_id=str(response.get("msg_id")) if ok else None,
                error=None if ok else f"Unexpected SMS status: {response}",
                latency_ms=elapsed_ms,
            )
        except (ProviderOutageError, ValueError) as exc:
            elapsed_ms = round((time.perf_counter() - start) * 1000, 2)
            return DeliveryResult(
                success=False,
                channel=self.channel_type,
                provider_name="LegacySmsSDK",
                error=str(exc),
                latency_ms=elapsed_ms,
            )


class TelegramBotAdapter(NotificationChannel):
    def __init__(self, telegram_sdk: TelegramBotSdk | None = None) -> None:
        self._sdk = telegram_sdk or TelegramBotSdk()

    @property
    def channel_type(self) -> ChannelType:
        return ChannelType.TELEGRAM

    def send(self, notification: Notification) -> DeliveryResult:
        start = time.perf_counter()
        markdown_text = (
            f"*{notification.subject}*\n{notification.body}"
            if notification.subject
            else notification.body
        )
        parse_mode = str(notification.metadata.get("parse_mode", "Markdown"))
        ok, info = self._sdk.post_chat_message(
            chat_id=notification.recipient,
            markdown_text=markdown_text,
            parse_mode=parse_mode,
        )
        elapsed_ms = round((time.perf_counter() - start) * 1000, 2)
        return DeliveryResult(
            success=ok,
            channel=self.channel_type,
            provider_name="TelegramBotAPI",
            message_id=info if ok else None,
            error=None if ok else info,
            latency_ms=elapsed_ms,
        )


class ChannelDecorator(NotificationChannel):
    def __init__(self, wrapped: NotificationChannel) -> None:
        self._wrapped = wrapped

    @property
    def channel_type(self) -> ChannelType:
        return self._wrapped.channel_type

    def send(self, notification: Notification) -> DeliveryResult:
        return self._wrapped.send(notification)


class LoggingChannelDecorator(ChannelDecorator):
    def send(self, notification: Notification) -> DeliveryResult:
        logger.info(
            "[Channel:%s] Sending notification=%s to=%s (priority=%s)",
            self.channel_type.value,
            notification.id,
            notification.recipient,
            notification.priority.value,
        )
        result = self._wrapped.send(notification)
        if result.success:
            logger.info(
                "[Channel:%s] Delivered notification=%s via=%s msg_id=%s (%.1f ms)",
                self.channel_type.value,
                notification.id,
                result.provider_name,
                result.message_id,
                result.latency_ms,
            )
        else:
            logger.warning(
                "[Channel:%s] Failed notification=%s via=%s error=%s",
                self.channel_type.value,
                notification.id,
                result.provider_name,
                result.error,
            )
        return result


class RateLimitDecorator(ChannelDecorator):
    def __init__(
        self,
        wrapped: NotificationChannel,
        max_calls: int = 5,
        period_seconds: float = 1.0,
        block: bool = True,
    ) -> None:
        super().__init__(wrapped)
        if max_calls <= 0:
            raise ValueError("max_calls must be positive")
        self._max_calls = max_calls
        self._period_seconds = period_seconds
        self._block = block
        self._timestamps: deque[float] = deque()

    def send(self, notification: Notification) -> DeliveryResult:
        now = time.monotonic()
        self._prune_expired(now)

        if len(self._timestamps) >= self._max_calls:
            oldest = self._timestamps[0]
            wait_time = self._period_seconds - (now - oldest)
            if wait_time > 0:
                if not self._block:
                    return DeliveryResult(
                        success=False,
                        channel=self.channel_type,
                        provider_name="RateLimiter",
                        error=(
                            f"Rate limit exceeded ({self._max_calls} calls / "
                            f"{self._period_seconds}s); try again in {wait_time:.2f}s."
                        ),
                    )
                time.sleep(wait_time)
                self._prune_expired(time.monotonic())

        self._timestamps.append(time.monotonic())
        return self._wrapped.send(notification)

    def _prune_expired(self, now: float) -> None:
        cutoff = now - self._period_seconds
        while self._timestamps and self._timestamps[0] <= cutoff:
            self._timestamps.popleft()


class RetryChannelDecorator(ChannelDecorator):
    def __init__(
        self,
        wrapped: NotificationChannel,
        max_retries: int = 2,
        base_delay_seconds: float = 0.02,
    ) -> None:
        super().__init__(wrapped)
        if max_retries < 0:
            raise ValueError("max_retries cannot be negative")
        self._max_retries = max_retries
        self._base_delay_seconds = base_delay_seconds

    def send(self, notification: Notification) -> DeliveryResult:
        last_result: DeliveryResult | None = None

        for attempt in range(self._max_retries + 1):
            notification.increment_attempts()
            result = self._wrapped.send(notification)
            if result.success:
                return result

            last_result = result
            if attempt < self._max_retries:
                backoff = self._base_delay_seconds * (2**attempt)
                reason = (
                    f"Retry {attempt + 1}/{self._max_retries} after error: {result.error}"
                )
                if notification.state_name in ("PENDING", "RETRYING"):
                    notification.mark_retrying(reason)
                if backoff > 0:
                    time.sleep(backoff)

        assert last_result is not None
        return last_result


@dataclass
class ChannelConfig:
    latency_seconds: float = 0.01
    failure_rate: float = 0.0
    force_fail: bool = False
    fail_first_n: int = 0
    enable_logging: bool = True
    max_retries: int = 2
    retry_base_delay: float = 0.02
    rate_limit_calls: int | None = None
    rate_limit_period: float = 1.0
    rate_limit_block: bool = True
    extra: dict[str, object] = field(default_factory=dict)


ChannelCreator = Callable[[ChannelConfig], NotificationChannel]


class NotificationChannelFactory:
    def __init__(self) -> None:
        self._creators: dict[ChannelType, ChannelCreator] = {
            ChannelType.EMAIL: self._create_email_channel,
            ChannelType.SMS: self._create_sms_channel,
            ChannelType.PUSH: self._create_push_channel,
            ChannelType.TELEGRAM: self._create_telegram_channel,
        }

    def register_channel(
        self, channel_type: ChannelType, creator: ChannelCreator
    ) -> None:
        self._creators[channel_type] = creator

    def create_channel(
        self,
        channel_type: ChannelType,
        config: ChannelConfig | None = None,
    ) -> NotificationChannel:
        cfg = config or ChannelConfig()
        creator = self._creators.get(channel_type)
        if creator is None:
            raise ValueError(f"Unsupported channel type: {channel_type}")

        channel = creator(cfg)
        return self._apply_decorators(channel, cfg)

    def create_all_channels(
        self,
        configs: dict[ChannelType, ChannelConfig] | None = None,
    ) -> dict[ChannelType, NotificationChannel]:
        cfg_map = configs or {}
        return {
            ch_type: self.create_channel(ch_type, cfg_map.get(ch_type))
            for ch_type in self._creators
        }

    @staticmethod
    def _apply_decorators(
        channel: NotificationChannel, cfg: ChannelConfig
    ) -> NotificationChannel:
        wrapped = channel
        if cfg.rate_limit_calls is not None and cfg.rate_limit_calls > 0:
            wrapped = RateLimitDecorator(
                wrapped,
                max_calls=cfg.rate_limit_calls,
                period_seconds=cfg.rate_limit_period,
                block=cfg.rate_limit_block,
            )
        if cfg.max_retries > 0:
            wrapped = RetryChannelDecorator(
                wrapped,
                max_retries=cfg.max_retries,
                base_delay_seconds=cfg.retry_base_delay,
            )
        if cfg.enable_logging:
            wrapped = LoggingChannelDecorator(wrapped)
        return wrapped

    @staticmethod
    def _create_email_channel(cfg: ChannelConfig) -> NotificationChannel:
        client = MockSmtpClient(
            latency_seconds=cfg.latency_seconds,
            failure_rate=cfg.failure_rate,
            force_fail=cfg.force_fail,
            fail_first_n=cfg.fail_first_n,
        )
        return EmailChannel(client)

    @staticmethod
    def _create_sms_channel(cfg: ChannelConfig) -> NotificationChannel:
        sdk = LegacySmsSdk(
            latency_seconds=cfg.latency_seconds,
            failure_rate=cfg.failure_rate,
            force_fail=cfg.force_fail,
            fail_first_n=cfg.fail_first_n,
        )
        return LegacySmsAdapter(sdk)

    @staticmethod
    def _create_push_channel(cfg: ChannelConfig) -> NotificationChannel:
        client = MockFirebaseClient(
            latency_seconds=cfg.latency_seconds,
            failure_rate=cfg.failure_rate,
            force_fail=cfg.force_fail,
            fail_first_n=cfg.fail_first_n,
        )
        return PushChannel(client)

    @staticmethod
    def _create_telegram_channel(cfg: ChannelConfig) -> NotificationChannel:
        sdk = TelegramBotSdk(
            latency_seconds=cfg.latency_seconds,
            failure_rate=cfg.failure_rate,
            force_fail=cfg.force_fail,
            fail_first_n=cfg.fail_first_n,
        )
        return TelegramBotAdapter(sdk)
