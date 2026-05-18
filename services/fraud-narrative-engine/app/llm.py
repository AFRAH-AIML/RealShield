"""
Provider-agnostic LLM facade.

Supports OpenAI-compatible HTTP APIs and deterministic local fallbacks for air-gapped demos.
"""

from __future__ import annotations

import os
from typing import Protocol


class LLMProvider(Protocol):
    def generate(self, prompt: str, system: str | None = None) -> str: ...


class TemplateProvider:
    """Rule-based investigator voice — zero external dependencies."""

    def generate(self, prompt: str, system: str | None = None) -> str:  # noqa: ARG002
        lines = [ln.strip() for ln in prompt.splitlines() if ln.strip()]
        headline = lines[0] if lines else "Fraud narrative unavailable."
        detail = " ".join(lines[1:3]) if len(lines) > 1 else ""
        return (
            "EXECUTIVE SUMMARY — "
            f"{headline}\n"
            "TECHNICAL SIGNALS — "
            f"{detail or 'Refer to assessment snapshot in Nexus.'}\n"
            "RECOMMENDED ACTIONS — Confirm device cohort, tighten OTP policy, and tag merchants for watchlist automation."
        )


class OpenAICompatibleProvider:
    """POST to an OpenAI-compatible /v1/chat/completions endpoint."""

    def __init__(self) -> None:
        import httpx

        self._client = httpx.Client(timeout=60.0)
        self._url = os.getenv("LLM_API_URL", "https://api.openai.com/v1/chat/completions")
        self._key = os.getenv("OPENAI_API_KEY", "")
        self._model = os.getenv("LLM_MODEL", "gpt-4o-mini")

    def generate(self, prompt: str, system: str | None = None) -> str:
        if not self._key:
            return prompt
        headers = {"Authorization": f"Bearer {self._key}", "Content-Type": "application/json"}
        messages = []
        if system:
            messages.append({"role": "system", "content": system})
        messages.append({"role": "user", "content": prompt})
        payload = {"model": self._model, "temperature": 0.2, "messages": messages}
        resp = self._client.post(self._url, headers=headers, json=payload)
        resp.raise_for_status()
        data = resp.json()
        return data["choices"][0]["message"]["content"].strip()


def get_provider() -> LLMProvider:
    if os.getenv("OPENAI_API_KEY"):
        return OpenAICompatibleProvider()
    return TemplateProvider()
