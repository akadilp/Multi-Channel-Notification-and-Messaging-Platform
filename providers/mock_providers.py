from __future__ import annotations

import random
import time
import uuid


class ProviderOutageError(RuntimeError):
    pass


class BaseMockProvider:
    def __init__(
        self,
        latency_seconds: float = 0.01,
        failure_rate: float = 0.0,
        force_fail: bool = False,
        fail_first_n: int = 0,
    ) -> None:
        self.latency_seconds = latency_seconds
        self.failure_rate = failure_rate
        self.force_fail = force_fail
        self.fail_first_n = fail_first_n
        self.call_count = 0

    def _simulate_network(self, provider_label: str) -> float:
        self.call_count += 1
        if self.latency_seconds > 0:
            time.sleep(self.latency_seconds)

        if self.force_fail:
            raise ProviderOutageError(
                f"{provider_label} is currently unavailable (forced outage)."
            )

        if self.call_count <= self.fail_first_n:
            raise ProviderOutageError(
                f"{provider_label} transient error on attempt #{self.call_count}."
            )

        if self.failure_rate > 0 and random.random() < self.failure_rate:
            raise ProviderOutageError(
                f"{provider_label} experienced a random network timeout."
            )

        return round(self.latency_seconds * 1000, 2)


class MockSmtpClient(BaseMockProvider):
    def send_mail(
        self,
        to_addr: str,
        subject_line: str,
        content: str,
        attachments: list[str] | None = None,
    ) -> str:
        self._simulate_network("MockSMTP")
        if "@" not in to_addr:
            raise ValueError(f"Invalid email address: {to_addr!r}")
        _att_count = len(attachments) if attachments else 0
        return f"smtp-{uuid.uuid4().hex[:6]}-att{_att_count}"


class LegacySmsSdk(BaseMockProvider):
    def transmit_text(
        self, phone_number: str, text_payload: str, urgent: bool = False
    ) -> dict[str, object]:
        self._simulate_network("LegacySmsSDK")
        if not phone_number.startswith("+"):
            raise ValueError(
                f"Phone number must include country code '+': {phone_number!r}"
            )
        truncated = text_payload[:160]
        return {
            "status_code": 200,
            "msg_id": f"sms-{uuid.uuid4().hex[:6]}",
            "urgent": urgent,
            "chars": len(truncated),
        }


class MockFirebaseClient(BaseMockProvider):
    def push_to_device(
        self,
        device_token: str,
        title: str,
        alert_body: str,
        badge: int = 1,
    ) -> str:
        self._simulate_network("FirebasePush")
        if not device_token:
            raise ValueError("Device token cannot be empty.")
        return f"fcm-{uuid.uuid4().hex[:6]}-b{badge}"


class TelegramBotSdk(BaseMockProvider):
    def post_chat_message(
        self,
        chat_id: str,
        markdown_text: str,
        parse_mode: str = "Markdown",
    ) -> tuple[bool, str]:
        try:
            self._simulate_network("TelegramBotAPI")
        except ProviderOutageError as exc:
            return False, str(exc)

        if not str(chat_id).strip():
            return False, "Telegram chat_id cannot be empty."
        return True, f"tg-{uuid.uuid4().hex[:6]} ({parse_mode})"
