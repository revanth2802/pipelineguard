from app.config import Settings
from app.integrations import _parse_json_response


def test_anthropic_is_preferred_when_both_keys_exist() -> None:
    settings = Settings(
        _env_file=None,
        anthropic_api_key="anthropic-test",
        openai_api_key="openai-test",
    )

    assert settings.ai_enabled is True
    assert settings.ai_provider == "Anthropic"
    assert settings.ai_model == "claude-sonnet-4-6"


def test_openai_remains_available_as_fallback() -> None:
    settings = Settings(_env_file=None, openai_api_key="openai-test")

    assert settings.ai_provider == "OpenAI"
    assert settings.ai_model == "gpt-4.1-mini"


def test_json_parser_accepts_plain_json_and_claude_fences() -> None:
    assert _parse_json_response('{"status": "ok"}') == {"status": "ok"}
    assert _parse_json_response(
        '```json\n{"status": "ok"}\n```'
    ) == {"status": "ok"}
