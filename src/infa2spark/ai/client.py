"""The language model behind the AI step.

`LLMClient` is the only thing the converter needs: a `complete()` method.
`AnthropicClient` is the real implementation. Tests use a fake one.
The API key is read from the ANTHROPIC_API_KEY environment variable and is never
written to a file or to the generated notebooks.
"""
from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from typing import Protocol

DEFAULT_MODEL = "claude-sonnet-5-5"
DEFAULT_GROQ_MODEL = "openai/gpt-oss-120b"   # Groq retired llama-3.3-70b-versatile on 2026-08-16
GROQ_URL = "https://api.groq.com/openai/v1/chat/completions"


class AIConfigError(Exception):
    """The AI step is switched on but cannot run (no key, package not installed)."""


class AIClientError(Exception):
    """A call to the model failed (network, rate limit, bad request). The converter falls back to a stub."""


class LLMClient(Protocol):
    model: str

    def complete(self, system: str, messages: list[dict]) -> str:
        """Send a system prompt and chat messages, return the reply text."""
        ...


class AnthropicClient:
    def __init__(self, model: str | None = None, api_key: str | None = None, max_tokens: int = 4096):
        key = api_key or os.environ.get("ANTHROPIC_API_KEY")
        if not key:
            raise AIConfigError(
                "ANTHROPIC_API_KEY is not set. Create an API key at console.anthropic.com "
                "(a Claude Pro chat subscription does not include API access) and set it as an environment variable.")
        try:
            import anthropic
        except ImportError as exc:  # pragma: no cover - depends on the environment
            raise AIConfigError("The 'anthropic' package is not installed. Run: pip install anthropic") from exc
        self._client = anthropic.Anthropic(api_key=key)
        self.model = model or os.environ.get("INFA2SPARK_AI_MODEL") or DEFAULT_MODEL
        self.max_tokens = max_tokens

    def complete(self, system: str, messages: list[dict]) -> str:
        import anthropic
        try:
            reply = self._client.messages.create(
                model=self.model, max_tokens=self.max_tokens, system=system, messages=messages)
        except anthropic.APIError as exc:
            raise AIClientError(f"Anthropic API error: {exc}") from exc
        return "".join(block.text for block in reply.content if getattr(block, "type", "") == "text")


class GroqClient:
    """Groq's OpenAI-compatible chat endpoint (free tier available). Uses only the standard library."""

    def __init__(self, model: str | None = None, api_key: str | None = None, max_tokens: int = 4096,
                 retries: int = 3):
        self.api_key = api_key or os.environ.get("GROQ_API_KEY")
        if not self.api_key:
            raise AIConfigError("GROQ_API_KEY is not set. Create a free key at console.groq.com/keys "
                                "and set it as an environment variable.")
        self.model = model or os.environ.get("INFA2SPARK_AI_MODEL") or DEFAULT_GROQ_MODEL
        self.max_tokens = max_tokens
        self.retries = retries

    def complete(self, system: str, messages: list[dict]) -> str:
        body = json.dumps({"model": self.model, "max_tokens": self.max_tokens, "temperature": 0,
                           "messages": [{"role": "system", "content": system}, *messages]}).encode()
        request = urllib.request.Request(GROQ_URL, data=body, method="POST", headers={
            "Authorization": f"Bearer {self.api_key}", "Content-Type": "application/json",
            "User-Agent": "infa2spark/0.1"})   # Groq's Cloudflare blocks Python's default agent (error 1010)
        for attempt in range(self.retries + 1):
            try:
                with urllib.request.urlopen(request, timeout=120) as response:
                    return json.loads(response.read())["choices"][0]["message"]["content"] or ""
            except urllib.error.HTTPError as exc:
                if exc.code == 429 and attempt < self.retries:      # free tier rate limit: wait and retry
                    time.sleep(min(float(exc.headers.get("retry-after") or 5 * 2 ** attempt), 60))
                    continue
                detail = exc.read().decode(errors="replace")[:300]
                raise AIClientError(f"Groq API error {exc.code}: {detail}") from exc
            except (urllib.error.URLError, TimeoutError, KeyError, ValueError) as exc:
                raise AIClientError(f"Groq call failed: {exc}") from exc
        raise AIClientError("Groq rate limit: still limited after retries")


def make_client(provider: str = "anthropic", model: str | None = None) -> LLMClient:
    provider = (provider or "anthropic").lower()
    if provider == "anthropic":
        return AnthropicClient(model=model)
    if provider == "groq":
        return GroqClient(model=model)
    raise AIConfigError(f"Unknown AI provider {provider!r}; use 'anthropic' or 'groq'")
