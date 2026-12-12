from __future__ import annotations

import time

import pytest

from channels import (
    ChannelConfig,
    LegacySmsAdapter,
    NotificationChannel,
    NotificationChannelFactory,
    RateLimitDecorator,
    RetryChannelDecorator,
    TelegramBotAdapter,
)
from models import (
    ChannelType,
    DeliveryResult,
    InvalidStateTransitionError,
    Notification,
    NotificationBuilder,
    NotificationValidationError,
    Priority,
)
from providers.mock_providers import LegacySmsSdk, TelegramBotSdk
from refactoring_case.after_refactoring import RefactoredNotificationManager
from refactoring_case.before_refactoring import BadNotificationManager
from service import (
    BatchStrategy,
    FailureAlertObserver,
    ImmediateStrategy,
    MetricsLoggerObserver,
    NotificationService,
    ScheduledStrategy,
)


def test_builder_valid_and_validation_errors() -> None:
    notif = (
        NotificationBuilder()
        .set_channel(ChannelType.EMAIL)
        .set_recipient("alice@example.com")
        .set_subject("Welcome")
        .set_body("Account ready.")
        .set_priority(Priority.HIGH)
        .add_metadata("tenant", "cs-101")
        .add_attachment("guide.pdf")
        .build()
    )
    assert notif.channel == ChannelType.EMAIL
    assert notif.recipient == "alice@example.com"
    assert notif.attachments == ["guide.pdf"]
    assert notif.state_name == "PENDING"

    with pytest.raises(NotificationValidationError):
        NotificationBuilder().set_channel(ChannelType.EMAIL).set_recipient(
            "not-an-email"
        ).set_body("Hello").build()

    with pytest.raises(NotificationValidationError):
        NotificationBuilder().set_channel(ChannelType.SMS).set_recipient(
            "+15550001"
        ).set_body("").build()


def test_adapters_unify_incompatible_sdks() -> None:
    sms_adapter: NotificationChannel = LegacySmsAdapter(
        LegacySmsSdk(latency_seconds=0.0)
    )
    tg_adapter: NotificationChannel = TelegramBotAdapter(
        TelegramBotSdk(latency_seconds=0.0)
    )

    sms_notif = (
        NotificationBuilder()
        .set_channel(ChannelType.SMS)
        .set_recipient("+15551234567")
        .set_body("OTP 123456")
        .build()
    )
    tg_notif = (
        NotificationBuilder()
        .set_channel(ChannelType.TELEGRAM)
        .set_recipient("chat_42")
        .set_subject("Build")
        .set_body("Passed")
        .build()
    )

    sms_res = sms_adapter.send(sms_notif)
    tg_res = tg_adapter.send(tg_notif)

    assert sms_res.success is True
    assert sms_res.provider_name == "LegacySmsSDK"
    assert tg_res.success is True
    assert tg_res.provider_name == "TelegramBotAPI"

    bad_tg = Notification(recipient="   ", channel=ChannelType.TELEGRAM, body="Hi")
    bad_res = tg_adapter.send(bad_tg)
    assert bad_res.success is False
    assert bad_res.error is not None


def test_state_lifecycle_and_invalid_transitions() -> None:
    notif = Notification(
        recipient="u@example.com", channel=ChannelType.EMAIL, body="Hi"
    )
    assert notif.state_name == "PENDING"

    notif.mark_retrying("transient glitch")
    assert notif.state_name == "RETRYING"

    notif.mark_sent("smtp-001")
    assert notif.state_name == "SENT"

    with pytest.raises(InvalidStateTransitionError):
        notif.mark_failed("late error")
    with pytest.raises(InvalidStateTransitionError):
        notif.move_to_dlq("should fail")

    failed_notif = Notification(
        recipient="u@example.com", channel=ChannelType.EMAIL, body="Hi"
    )
    failed_notif.mark_failed("timeout")
    assert failed_notif.state_name == "FAILED"
    failed_notif.move_to_dlq("max retries reached")
    assert failed_notif.state_name == "DEAD_LETTER"


def test_strategy_switching_immediate_scheduled_and_batch() -> None:
    service = NotificationService(
        channel_configs={
            ChannelType.EMAIL: ChannelConfig(
                latency_seconds=0.0, enable_logging=False
            )
        },
        batch_strategy=BatchStrategy(batch_size=3),
        scheduled_strategy=ScheduledStrategy(
            default_delay_seconds=0.01, defer_to_queue=True
        ),
    )
    metrics = MetricsLoggerObserver()
    service.subscribe(metrics)

    n1 = Notification(
        recipient="a@x.com",
        channel=ChannelType.EMAIL,
        body="One",
        subject="S1",
        priority=Priority.LOW,
    )
    n2 = Notification(
        recipient="a@x.com",
        channel=ChannelType.EMAIL,
        body="Two",
        subject="S2",
        priority=Priority.LOW,
    )
    assert service.send(n1) is None
    assert service.send(n2) is None
    assert service.batch_strategy.buffered_count == 2

    flushed = service.flush_batches()
    assert len(flushed) == 1
    assert flushed[0].success is True
    assert metrics.channel_sent_counts["email"] == 1

    n_sched = Notification(
        recipient="b@x.com",
        channel=ChannelType.EMAIL,
        body="Later",
        scheduled_delay_seconds=0.01,
    )
    assert service.send(n_sched) is None
    assert service.scheduled_strategy.pending_count == 1
    assert service.process_scheduled() == []
    time.sleep(0.02)
    due_results = service.process_scheduled()
    assert len(due_results) == 1
    assert due_results[0].success is True

    n_imm = Notification(
        recipient="c@x.com", channel=ChannelType.EMAIL, body="Now"
    )
    res = service.send(n_imm, strategy=ImmediateStrategy())
    assert res is not None and res.success is True


def test_retry_and_rate_limit_decorators() -> None:
    flaky_sdk = LegacySmsSdk(latency_seconds=0.0, fail_first_n=2)
    retrying_channel = RetryChannelDecorator(
        LegacySmsAdapter(flaky_sdk), max_retries=2, base_delay_seconds=0.0
    )
    notif = Notification(
        recipient="+15551112222", channel=ChannelType.SMS, body="Ping"
    )
    res = retrying_channel.send(notif)

    assert res.success is True
    assert notif.attempt_count == 3
    assert notif.state_name == "RETRYING"

    limited = RateLimitDecorator(
        LegacySmsAdapter(LegacySmsSdk(latency_seconds=0.0)),
        max_calls=2,
        period_seconds=10.0,
        block=False,
    )
    assert limited.send(notif).success is True
    assert limited.send(notif).success is True
    blocked = limited.send(notif)
    assert blocked.success is False
    assert blocked.provider_name == "RateLimiter"


def test_fallback_routing_and_dlq_with_observers() -> None:
    recovery_configs = {
        ChannelType.PUSH: ChannelConfig(
            latency_seconds=0.0,
            force_fail=True,
            max_retries=1,
            retry_base_delay=0.0,
            enable_logging=False,
        ),
        ChannelType.SMS: ChannelConfig(
            latency_seconds=0.0,
            fail_first_n=1,
            max_retries=1,
            retry_base_delay=0.0,
            enable_logging=False,
        ),
    }
    recovery_service = NotificationService(channel_configs=recovery_configs)
    recovered_notif = (
        NotificationBuilder()
        .set_channel(ChannelType.PUSH)
        .set_recipient("dev-token")
        .set_body("Fallback recovery check")
        .set_fallback_channels([ChannelType.SMS])
        .add_metadata("fallback_recipients", {ChannelType.SMS: "+15559990000"})
        .build()
    )
    rec_res = recovery_service.send(recovered_notif)
    assert rec_res is not None and rec_res.success is True
    assert recovered_notif.channel == ChannelType.SMS
    assert recovered_notif.state_name == "SENT"

    configs = {
        ChannelType.PUSH: ChannelConfig(
            latency_seconds=0.0,
            force_fail=True,
            max_retries=1,
            retry_base_delay=0.0,
            enable_logging=False,
        ),
        ChannelType.SMS: ChannelConfig(
            latency_seconds=0.0,
            force_fail=True,
            max_retries=1,
            retry_base_delay=0.0,
            enable_logging=False,
        ),
        ChannelType.EMAIL: ChannelConfig(
            latency_seconds=0.0,
            force_fail=True,
            max_retries=1,
            retry_base_delay=0.0,
            enable_logging=False,
        ),
    }
    service = NotificationService(channel_configs=configs)
    metrics = MetricsLoggerObserver()
    alerts = FailureAlertObserver()
    service.subscribe(metrics)
    service.subscribe(alerts)

    notif = (
        NotificationBuilder()
        .set_channel(ChannelType.PUSH)
        .set_recipient("dev-token")
        .set_body("Critical outage")
        .set_fallback_channels([ChannelType.SMS, ChannelType.EMAIL])
        .add_metadata(
            "fallback_recipients",
            {ChannelType.SMS: "+15559998888", ChannelType.EMAIL: "ops@example.com"},
        )
        .build()
    )
    result = service.send(notif)

    assert result is not None and result.success is False
    assert notif.state_name == "DEAD_LETTER"
    assert len(service.dead_letter_queue) == 1
    assert metrics.state_counts["DEAD_LETTER"] == 1
    assert any("DEAD_LETTER" in msg for msg in alerts.alerts)


def test_factory_custom_channel_registration() -> None:
    class CustomStubChannel(NotificationChannel):
        @property
        def channel_type(self) -> ChannelType:
            return ChannelType.EMAIL

        def send(self, notification: Notification) -> DeliveryResult:
            return DeliveryResult(
                success=True,
                channel=ChannelType.EMAIL,
                provider_name="CustomStub",
                message_id="stub-123",
            )

    factory = NotificationChannelFactory()
    factory.register_channel(ChannelType.EMAIL, lambda _cfg: CustomStubChannel())
    channel = factory.create_channel(
        ChannelType.EMAIL, ChannelConfig(enable_logging=False, max_retries=0)
    )
    notif = Notification(recipient="x@y.com", channel=ChannelType.EMAIL, body="Test")
    res = channel.send(notif)
    assert res.success is True
    assert res.provider_name == "CustomStub"


def test_refactoring_before_and_after_equivalence() -> None:
    bad = BadNotificationManager()
    bad_res = bad.send_notification("email", "user@example.com", "Subj", "Body")
    assert bad_res.startswith("SENT:")

    good = RefactoredNotificationManager(latency_seconds=0.0)
    good_res = good.send_notification(
        ChannelType.EMAIL, "user@example.com", "Subj", "Body"
    )
    assert good_res is not None
    assert good_res.success is True
    assert good.metrics.channel_sent_counts["email"] == 1
