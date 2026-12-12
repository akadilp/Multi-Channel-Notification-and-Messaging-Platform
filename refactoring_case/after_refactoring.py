from __future__ import annotations

from channels import ChannelConfig, NotificationChannelFactory
from models import ChannelType, DeliveryResult, NotificationBuilder, Priority
from service import (
    BatchStrategy,
    DeliveryStrategy,
    FailureAlertObserver,
    ImmediateStrategy,
    MetricsLoggerObserver,
    NotificationService,
    ScheduledStrategy,
)


class RefactoredNotificationManager:
    def __init__(self, latency_seconds: float = 0.005) -> None:
        self.metrics = MetricsLoggerObserver()
        self.alerts = FailureAlertObserver()

        factory = NotificationChannelFactory()
        configs = {
            ch: ChannelConfig(
                latency_seconds=latency_seconds,
                max_retries=2,
                retry_base_delay=0.01,
                enable_logging=True,
            )
            for ch in ChannelType
        }

        self._service = NotificationService(
            factory=factory,
            channel_configs=configs,
            batch_strategy=BatchStrategy(batch_size=2),
            scheduled_strategy=ScheduledStrategy(default_delay_seconds=0.02),
        )
        self._service.subscribe(self.metrics)
        self._service.subscribe(self.alerts)

        self._strategies: dict[str, DeliveryStrategy] = {
            "immediate": ImmediateStrategy(),
            "scheduled": self._service.scheduled_strategy,
            "batch": self._service.batch_strategy,
        }

    def send_notification(
        self,
        channel: ChannelType,
        recipient: str,
        subject: str,
        body: str,
        mode: str = "immediate",
        delay_seconds: float = 0.0,
    ) -> DeliveryResult | None:
        notification = (
            NotificationBuilder()
            .set_channel(channel)
            .set_recipient(recipient)
            .set_subject(subject)
            .set_body(body)
            .set_priority(Priority.LOW if mode == "batch" else Priority.NORMAL)
            .set_scheduled_delay(delay_seconds)
            .build()
        )

        strategy = self._strategies.get(mode)
        if strategy is None:
            raise ValueError(f"Unknown mode: {mode}")

        return self._service.send(notification, strategy=strategy)

    def flush_batches(self) -> list[DeliveryResult]:
        return self._service.flush_batches()
