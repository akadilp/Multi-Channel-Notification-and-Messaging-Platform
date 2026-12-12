from __future__ import annotations

import logging

from channels import ChannelConfig, NotificationChannelFactory
from models import ChannelType, NotificationBuilder, Priority
from refactoring_case.after_refactoring import RefactoredNotificationManager
from refactoring_case.before_refactoring import BadNotificationManager
from service import (
    BatchStrategy,
    FailureAlertObserver,
    MetricsLoggerObserver,
    NotificationService,
    ScheduledStrategy,
)


def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(message)s",
        datefmt="%H:%M:%S",
    )


def print_header(title: str) -> None:
    print("\n" + "=" * 72)
    print(f" {title}")
    print("=" * 72)


def scenario_1_multi_channel_dispatch() -> None:
    print_header("SCENARIO 1: Multi-Channel Dispatch (Builder + Factory + Adapters)")

    configs = {
        ch: ChannelConfig(
            latency_seconds=0.01,
            max_retries=2,
            retry_base_delay=0.01,
            rate_limit_calls=10,
            rate_limit_period=1.0,
            enable_logging=True,
        )
        for ch in ChannelType
    }
    service = NotificationService(
        factory=NotificationChannelFactory(),
        channel_configs=configs,
        scheduled_strategy=ScheduledStrategy(default_delay_seconds=0.02),
    )
    metrics = MetricsLoggerObserver()
    service.subscribe(metrics)

    builder = NotificationBuilder()
    notifications = [
        builder.set_channel(ChannelType.EMAIL)
        .set_recipient("student@university.edu")
        .set_subject("Assignment Submitted")
        .set_body("Your Software Design project archive was uploaded.")
        .set_priority(Priority.HIGH)
        .add_attachment("report.pdf")
        .build(),
        builder.set_channel(ChannelType.SMS)
        .set_recipient("+15551234567")
        .set_subject("2FA Code")
        .set_body("Use verification code 482910 within 5 minutes.")
        .set_priority(Priority.URGENT)
        .build(),
        builder.set_channel(ChannelType.PUSH)
        .set_recipient("fcm-device-token-99")
        .set_subject("Grade Posted")
        .set_body("Software Design Lab #4 has been graded.")
        .add_metadata("badge", 3)
        .build(),
        builder.set_channel(ChannelType.TELEGRAM)
        .set_recipient("tg_chat_404")
        .set_subject("Reminder")
        .set_body("Team sync starts in 15 minutes.")
        .set_scheduled_delay(0.02)
        .build(),
    ]

    for notif in notifications:
        result = service.send(notif)
        status = "OK" if result and result.success else "FAILED"
        print(
            f" -> [{notif.channel.value.upper()}] status={status}, "
            f"state={notif.state_name}, msg_id={result.message_id if result else None}"
        )

    print("Metrics summary:", metrics.summary())


def scenario_2_batch_digest_delivery() -> None:
    print_header("SCENARIO 2: Batch Strategy Grouping Low-Priority Notifications")

    service = NotificationService(
        channel_configs={
            ChannelType.EMAIL: ChannelConfig(latency_seconds=0.005, enable_logging=True)
        },
        batch_strategy=BatchStrategy(batch_size=3),
    )
    metrics = MetricsLoggerObserver()
    service.subscribe(metrics)

    builder = NotificationBuilder()
    low_priority_items = [
        ("Forum Reply", "Alex replied to your thread on State Pattern."),
        ("Weekly Summary", "3 teammates pushed commits today."),
        ("Newsletter", "Department seminar scheduled for Friday."),
    ]

    for idx, (subj, body) in enumerate(low_priority_items, start=1):
        notif = (
            builder.set_channel(ChannelType.EMAIL)
            .set_recipient("digest-user@university.edu")
            .set_subject(subj)
            .set_body(body)
            .set_priority(Priority.LOW)
            .build()
        )
        res = service.send(notif)
        print(
            f"Item #{idx} dispatched -> immediate_result={res is not None}, "
            f"buffered={service.batch_strategy.buffered_count}"
        )

    print("Metrics after batch flush:", metrics.summary())


def scenario_3_outage_retry_fallback_dlq() -> None:
    print_header("SCENARIO 3: Provider Outage -> Retry -> Fallback -> DLQ + Observers")

    part_a_configs = {
        ChannelType.PUSH: ChannelConfig(
            latency_seconds=0.005, force_fail=True, max_retries=2, retry_base_delay=0.01
        ),
        ChannelType.SMS: ChannelConfig(
            latency_seconds=0.005, fail_first_n=1, max_retries=2, retry_base_delay=0.01
        ),
        ChannelType.EMAIL: ChannelConfig(latency_seconds=0.005),
    }
    service_a = NotificationService(channel_configs=part_a_configs)
    metrics_a = MetricsLoggerObserver()
    alerts_a = FailureAlertObserver()
    service_a.subscribe(metrics_a)
    service_a.subscribe(alerts_a)

    notif_fallback = (
        NotificationBuilder()
        .set_channel(ChannelType.PUSH)
        .set_recipient("device-xyz")
        .set_subject("Security Alert")
        .set_body("New sign-in detected from Windows workstation.")
        .set_priority(Priority.HIGH)
        .set_fallback_channels([ChannelType.SMS, ChannelType.EMAIL])
        .add_metadata(
            "fallback_recipients",
            {ChannelType.SMS: "+15559876543", ChannelType.EMAIL: "sec@university.edu"},
        )
        .build()
    )
    res_a = service_a.send(notif_fallback)
    print(
        f"Part A (Fallback recovery): success={res_a.success if res_a else False}, "
        f"final_channel={notif_fallback.channel.value}, state={notif_fallback.state_name}"
    )
    print("Lifecycle history:", " | ".join(notif_fallback.history))

    outage_configs = {
        ch: ChannelConfig(
            latency_seconds=0.005, force_fail=True, max_retries=1, retry_base_delay=0.01
        )
        for ch in ChannelType
    }
    service_b = NotificationService(channel_configs=outage_configs)
    metrics_b = MetricsLoggerObserver()
    alerts_b = FailureAlertObserver()
    service_b.subscribe(metrics_b)
    service_b.subscribe(alerts_b)

    notif_dlq = (
        NotificationBuilder()
        .set_channel(ChannelType.TELEGRAM)
        .set_recipient("chat_999")
        .set_subject("Payment Receipt")
        .set_body("Invoice #1024 processed.")
        .set_fallback_channels([ChannelType.EMAIL])
        .add_metadata(
            "fallback_recipients", {ChannelType.EMAIL: "billing@university.edu"}
        )
        .build()
    )
    res_b = service_b.send(notif_dlq)
    print(
        f"Part B (Total outage -> DLQ): success={res_b.success if res_b else False}, "
        f"state={notif_dlq.state_name}, dlq_size={len(service_b.dead_letter_queue)}"
    )
    print("Failure alerts recorded:", len(alerts_b.alerts))
    print("Metrics summary:", metrics_b.summary())


def scenario_4_refactoring_comparison() -> None:
    print_header("SCENARIO 4: Before Refactoring vs After Refactoring")

    print("--- Running BadNotificationManager (before_refactoring.py) ---")
    bad = BadNotificationManager()
    bad_email = bad.send_notification(
        "email", "alice@university.edu", "Lab Notice", "Bring laptop tomorrow."
    )
    bad_sms = bad.send_notification(
        "sms", "+15550001111", "Lab Notice", "Room changed to B-204."
    )
    print(f"BadManager results: {bad_email}, {bad_sms} (sent={bad.sent_count})")

    print("\n--- Running RefactoredNotificationManager (after_refactoring.py) ---")
    good = RefactoredNotificationManager()
    good_email = good.send_notification(
        ChannelType.EMAIL, "alice@university.edu", "Lab Notice", "Bring laptop tomorrow."
    )
    good_sms = good.send_notification(
        ChannelType.SMS, "+15550001111", "Lab Notice", "Room changed to B-204."
    )
    print(
        f"RefactoredManager results: email={good_email.message_id if good_email else None}, "
        f"sms={good_sms.message_id if good_sms else None}"
    )
    print("Refactored metrics:", good.metrics.summary())


def main() -> None:
    configure_logging()
    scenario_1_multi_channel_dispatch()
    scenario_2_batch_digest_delivery()
    scenario_3_outage_retry_fallback_dlq()
    scenario_4_refactoring_comparison()


if __name__ == "__main__":
    main()
