from __future__ import annotations

import time

from providers.mock_providers import (
    LegacySmsSdk,
    MockFirebaseClient,
    MockSmtpClient,
    ProviderOutageError,
    TelegramBotSdk,
)


class BadNotificationManager:
    def __init__(self) -> None:
        self.smtp = MockSmtpClient(latency_seconds=0.005)
        self.sms_sdk = LegacySmsSdk(latency_seconds=0.005)
        self.firebase = MockFirebaseClient(latency_seconds=0.005)
        self.telegram = TelegramBotSdk(latency_seconds=0.005)

        self.batch_queue: list[tuple[str, str, str, str]] = []
        self.sent_count = 0
        self.failed_count = 0

    def send_notification(
        self,
        channel: str,
        recipient: str,
        subject: str,
        body: str,
        mode: str = "immediate",
        delay_seconds: float = 0.0,
    ) -> str:
        if not recipient or not body:
            raise ValueError("Recipient and body are required.")

        if mode == "scheduled":
            if delay_seconds > 0:
                time.sleep(delay_seconds)
        elif mode == "batch":
            self.batch_queue.append((channel, recipient, subject, body))
            if len(self.batch_queue) < 2:
                return "QUEUED_IN_BATCH"
            results = []
            while self.batch_queue:
                ch, rec, subj, msg = self.batch_queue.pop(0)
                results.append(self._dispatch_single(ch, rec, subj, msg))
            return f"BATCH_FLUSHED({len(results)})"
        elif mode != "immediate":
            raise ValueError(f"Unknown mode: {mode}")

        return self._dispatch_single(channel, recipient, subject, body)

    def _dispatch_single(
        self, channel: str, recipient: str, subject: str, body: str
    ) -> str:
        if channel == "email":
            for attempt in range(3):
                try:
                    msg_id = self.smtp.send_mail(recipient, subject, body)
                    self.sent_count += 1
                    print(f"[BAD-LOG] Email sent to {recipient}: {msg_id}")
                    return f"SENT:{msg_id}"
                except (ProviderOutageError, ValueError) as exc:
                    if attempt == 2:
                        self.failed_count += 1
                        print(f"[BAD-ALERT] Email failed: {exc}")
                        return f"FAILED:{exc}"
                    time.sleep(0.01)

        elif channel == "sms":
            for attempt in range(3):
                try:
                    resp = self.sms_sdk.transmit_text(recipient, f"{subject}: {body}")
                    self.sent_count += 1
                    print(f"[BAD-LOG] SMS sent to {recipient}: {resp['msg_id']}")
                    return f"SENT:{resp['msg_id']}"
                except (ProviderOutageError, ValueError) as exc:
                    if attempt == 2:
                        self.failed_count += 1
                        print(f"[BAD-ALERT] SMS failed: {exc}")
                        return f"FAILED:{exc}"
                    time.sleep(0.01)

        elif channel == "push":
            for attempt in range(3):
                try:
                    msg_id = self.firebase.push_to_device(recipient, subject, body)
                    self.sent_count += 1
                    print(f"[BAD-LOG] Push sent to {recipient}: {msg_id}")
                    return f"SENT:{msg_id}"
                except (ProviderOutageError, ValueError) as exc:
                    if attempt == 2:
                        self.failed_count += 1
                        print(f"[BAD-ALERT] Push failed: {exc}")
                        return f"FAILED:{exc}"
                    time.sleep(0.01)

        elif channel == "telegram":
            for attempt in range(3):
                ok, info = self.telegram.post_chat_message(
                    recipient, f"*{subject}*\n{body}"
                )
                if ok:
                    self.sent_count += 1
                    print(f"[BAD-LOG] Telegram sent to {recipient}: {info}")
                    return f"SENT:{info}"
                if attempt == 2:
                    self.failed_count += 1
                    print(f"[BAD-ALERT] Telegram failed: {info}")
                    return f"FAILED:{info}"
                time.sleep(0.01)

        else:
            raise ValueError(f"Unsupported channel: {channel}")

        return "FAILED:unknown"
