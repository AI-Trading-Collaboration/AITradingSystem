"""RISK-018: the daily risk-event precheck asks the local model first; OpenAI is the backup.

Every HTTP call here is a fake or a throw-away server on this machine; no model is contacted.
"""

from __future__ import annotations

import copy
import json
import threading
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import requests
from pydantic import ValidationError

from ai_trading_system import llm_precheck, local_llm_precheck
from ai_trading_system.cli_commands import score_daily as score_daily_cli
from ai_trading_system.config import (
    DataSourceConfig,
    DataSourceLlmPermissionConfig,
    DataSourcesConfig,
    RiskEventsConfig,
    load_risk_events,
)
from ai_trading_system.llm_precheck import (
    LlmClaimPrecheckInput,
    OpenAIJsonResponse,
    openai_llm_claim_response_format,
    run_openai_claim_precheck,
)
from ai_trading_system.llm_request_profiles import (
    LlmRequestProfile,
    LocalFirstProfile,
    load_llm_request_profiles,
)
from ai_trading_system.local_llm_precheck import (
    LOCAL_DECISION_RULES,
    LOCAL_LLM_PROMPT_VERSION,
    LocalClaimPrecheckResult,
    run_local_claim_precheck,
)
from ai_trading_system.official_policy_sources import OfficialPolicyCandidate
from ai_trading_system.risk_event_llm_formal import build_llm_formal_assessment_report
from ai_trading_system.risk_event_prereview import (
    RiskEventPreReviewImportReport,
    render_risk_event_prereview_import_report,
    run_openai_risk_event_prereview_for_official_candidates,
    write_risk_event_prereview_queue,
)

GLIMMER = "muse-glimmer-1.5-30b-uncensored-iq4_xs"
DAILY = "risk_event_daily_official_precheck"
CHIP = "ai_chip_export_control_upgrade"
NOW = datetime(2026, 12, 23, 3, 0, tzinfo=UTC)
AS_OF = date(2026, 12, 22)
# Offline test of 2026-12-23 (requirement section 3): the exact text the local model was tested on.
RULES_SHA256 = "ddde00825b82cc17f36814587dec57753fc352bb46a3313d154fc75eca1bea39"
# Requests to OpenAI must not change; computed on main 2a1792b1 before RISK-018.
OPENAI_PLAIN_SHA256 = "f684aa3609e25f795e30f6326ce8b614d380f738667a5b2d2594b846f51e215e"
OPENAI_REGISTERED_SHA256 = "b96ea0df4f3e3cba0857161ad21b076ab2f23329b4d20e7b65deabaf6f27db4a"


@pytest.fixture(autouse=True)
def waits(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Record the waits before a retry instead of sleeping (local and OpenAI)."""
    recorded: list[float] = []
    monkeypatch.setattr(local_llm_precheck, "_retry_sleep", recorded.append)
    monkeypatch.setattr(llm_precheck, "_retry_sleep", lambda seconds: None)
    return recorded


def _settings(**overrides: Any) -> LocalFirstProfile:
    active = load_llm_request_profiles().get_profile(DAILY).active_local_first
    assert active is not None
    return LocalFirstProfile.model_validate({**active.model_dump(), **overrides})


def _claim(
    status: str = "irrelevant",
    level: str = "none",
    risk_ids: tuple[str, ...] = (),
    action: str = "none",
) -> dict[str, Any]:
    flagged = status not in {"none", "irrelevant"}
    return {
        "claim_id": "claim_001",
        "claim_text_zh": "测试断言。",
        "source_span_ref": "source_title",
        "affected_tickers": [],
        "affected_nodes": [],
        "claim_type": "risk_event" if flagged else "other",
        "novelty": "new",
        "impact_horizon": "short_term",
        "evidence_grade_suggestion": "A",
        "confidence": 0.8,
        "conflicts_or_uncertainties": [],
        "required_review_questions": ["是否已经生效？"],
        "risk_event_candidate": {
            "risk_id_candidate": list(risk_ids),
            "status_candidate": status,
            "level_candidate": level,
            "severity_candidate": "none",
            "probability_candidate": "none",
            "scope_candidate": "none",
            "time_sensitivity_candidate": "none",
            "action_class_candidate": action,
            "missing_confirmations": [],
            "review_questions": [],
        },
        "thesis_signal_match": [],
        "manual_review_status": "pending_review",
        "prohibited_actions_ack": True,
    }


def _output(*claims: dict[str, Any]) -> dict[str, Any]:
    return {
        "overall_summary_zh": "测试摘要。",
        "claims": list(claims or (_claim(),)),
        "prohibited_actions_ack": True,
    }


ACTIVE = _output(_claim("active_candidate", "L2", (CHIP,), "manual_review"))
IRRELEVANT = _output()


def _chat(output: Any = IRRELEVANT, *, finish: str = "stop", status: int = 200) -> Any:
    content = output if isinstance(output, str) or output is None else json.dumps(output)
    return OpenAIJsonResponse(
        status_code=status,
        headers={"content-type": "application/json"},
        body={
            "id": "chatcmpl-test",
            "choices": [
                {
                    "finish_reason": finish,
                    "message": {
                        "role": "assistant",
                        "content": content,
                        "reasoning_content": "想一想",
                    },
                }
            ],
        },
    )


def _http_error(status: int) -> OpenAIJsonResponse:
    return OpenAIJsonResponse(status, {}, {"error": {"message": f"status {status}"}})


def _refused() -> requests.ConnectionError:
    return requests.ConnectionError("[WinError 10061] refused")


class _Local:
    """A fake local service: a list of steps, or a function of the user message."""

    def __init__(self, steps: list[Any] | Callable[[dict[str, Any]], Any]) -> None:
        self.steps = steps
        self.calls: list[SimpleNamespace] = []
        self._lock = threading.Lock()
        self.overlapped = False

    def __call__(
        self,
        url: str,
        headers: Mapping[str, str],
        payload: Mapping[str, Any],
        timeout: float,
    ) -> OpenAIJsonResponse:
        if not self._lock.acquire(blocking=False):
            self.overlapped = True
            raise AssertionError("two local requests at once")
        try:
            body = copy.deepcopy(dict(payload))
            self.calls.append(
                SimpleNamespace(url=url, headers=dict(headers), payload=body, timeout=timeout)
            )
            if callable(self.steps):
                step = self.steps(json.loads(body["messages"][1]["content"]))
            else:
                step = self.steps[len(self.calls) - 1]
            if isinstance(step, BaseException):
                raise step
            assert isinstance(step, OpenAIJsonResponse)
            return step
        finally:
            self._lock.release()

    @property
    def titles(self) -> list[str]:
        return [
            json.loads(call.payload["messages"][1]["content"])["source_title"]
            for call in self.calls
        ]


class _OpenAI:
    """A fake OpenAI Responses endpoint that always gives the same answer."""

    def __init__(self, output: Any = IRRELEVANT, *, status: int = 200) -> None:
        self.output = output
        self.status = status
        self.payloads: list[dict[str, Any]] = []

    def __call__(
        self,
        _url: str,
        _headers: Mapping[str, str],
        payload: Mapping[str, Any],
        _timeout: float,
    ) -> OpenAIJsonResponse:
        self.payloads.append(copy.deepcopy(dict(payload)))
        if self.status != 200:
            return _http_error(self.status)
        text = json.dumps(self.output)
        return OpenAIJsonResponse(
            200,
            {"x-request-id": "req_openai"},
            {
                "id": "resp_openai",
                "output": [{"type": "message", "content": [{"type": "output_text", "text": text}]}],
            },
        )

    @property
    def titles(self) -> list[str]:
        return [json.loads(p["input"][1]["content"])["source_title"] for p in self.payloads]


def _sources(*, external: bool = True, cache: bool = True) -> DataSourcesConfig:
    return DataSourcesConfig(
        sources=[
            DataSourceConfig(
                source_id="official_bis_federal_register_notices",
                provider="Federal Register API",
                source_type="primary_source",
                status="active",
                domains=["news_events", "risk_events"],
                endpoint="https://example.test",
                adapter="test",
                cadence="event_driven",
                audit_fields=[
                    "provider",
                    "endpoint",
                    "request_parameters",
                    "downloaded_at",
                    "row_count",
                    "checksum",
                ],
                validation_checks=["schema"],
                limitations=["test source"],
                llm_permission=DataSourceLlmPermissionConfig(
                    license_scope="test_scope",
                    personal_use_only=True,
                    external_llm_allowed=external,
                    cache_allowed=cache,
                    redistribution_allowed=False,
                    max_content_sent_level="metadata_only",
                    approval_ref="owner_test_approval",
                    reviewed_at=date(2026, 5, 4),
                ),
            )
        ]
    )


def _packet(title: str = "Revisions to chip license requirements") -> LlmClaimPrecheckInput:
    return LlmClaimPrecheckInput(
        precheck_id="precheck:test:1",
        source_id="official_bis_federal_register_notices",
        source_url="https://www.federalregister.gov/d/2026-00001",
        source_name="Federal Register API / BIS notices",
        source_title=title,
        published_at=date(2026, 12, 21),
        captured_at=date(2026, 12, 22),
        content_text=f"source_title: {title}",
        content_sent_level="metadata_only",
        notes="test",
    )


def _one_rule() -> RiskEventsConfig:
    """The registered risk events cut to one rule with fixed text (stable golden values)."""
    config = load_risk_events()
    rule = config.event_rules[0].model_copy(
        update={"event_id": "test_event", "name": "名", "level": "L2", "description": "说明"}
    )
    return config.model_copy(update={"event_rules": [rule]})


def _ask(
    local: _Local,
    *,
    packet: LlmClaimPrecheckInput | None = None,
    settings: LocalFirstProfile | None = None,
    sources: DataSourcesConfig | None = None,
    risk_events: RiskEventsConfig | None = None,
    cache_dir: Path | None = None,
    now: datetime = NOW,
) -> LocalClaimPrecheckResult:
    return run_local_claim_precheck(
        packet or _packet(),
        settings=settings or _settings(),
        risk_events=risk_events or load_risk_events(),
        data_sources=sources or _sources(),
        cache_dir=cache_dir,
        cache_ttl_seconds=24 * 3600,
        generated_at=now,
        http_post_json=local,
    )


def _digest(value: Any) -> str:
    return sha256(json.dumps(value, ensure_ascii=False).encode("utf-8")).hexdigest()


# --- configuration ---------------------------------------------------------------------------


def test_the_daily_profile_asks_glimmer_first_and_keeps_the_openai_values() -> None:
    config = load_llm_request_profiles()
    profile = config.get_profile(DAILY)

    assert config.policy_metadata.version == "llm_request_profiles_v2_local_first_2026-12-23"
    assert _settings().model_dump() == {
        "enabled": True,
        "provider": "local",
        "api_family": "chat_completions",
        "prompt_version": "llm_claim_precheck_v3_local",
        "endpoint": "http://127.0.0.1:8080/v1/chat/completions",
        "model": GLIMMER,
        "reasoning_effort": "low",
        "temperature": 1.0,
        "top_p": 0.95,
        "top_k": 64,
        "max_tokens": 5000,
        "timeout_seconds": 300.0,
        "max_attempts": 2,
        "unavailable_retry_wait_seconds": 60.0,
    }
    assert (profile.provider, profile.api_family, profile.model) == (
        "openai",
        "responses",
        "gpt-5.5",
    )
    assert profile.endpoint == "https://api.openai.com/v1/responses"
    others = [item for item in config.profiles if item.profile_id != DAILY]
    assert len(others) == 3
    assert all(item.local_first is None and item.active_local_first is None for item in others)


def test_disabled_local_first_is_not_active() -> None:
    raw = load_llm_request_profiles().get_profile(DAILY).model_dump()
    raw["local_first"]["enabled"] = False

    profile = LlmRequestProfile.model_validate(raw)

    assert profile.local_first is not None
    assert profile.active_local_first is None


@pytest.mark.parametrize(
    "override",
    [
        {"endpoint": "https://api.openai.com/v1/chat/completions"},
        {"endpoint": "http://192.168.1.5:8080/v1/chat/completions"},
        {"endpoint": "http://127.0.0.1.example.com/v1/chat/completions"},
        {"endpoint": "127.0.0.1:8080"},
        {"endpoint": "https://127.0.0.1:8080/v1/chat/completions"},
        {"reasoning_effort": "none"},
        {"reasoning_effort": "minimal"},
        {"prompt_version": "llm_claim_precheck_v2"},
        {"max_attempts": 0},
        {"max_attempts": 4},
        {"timeout_seconds": 0},
        {"max_token": 1},
    ],
)
def test_local_first_settings_reject_wrong_values(override: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        _settings(**override)


# --- the request -----------------------------------------------------------------------------


def test_local_request_is_the_tested_prompt_and_format() -> None:
    local = _Local([_chat()])
    openai = _OpenAI()

    result = _ask(local)
    run_openai_claim_precheck(
        _packet(),
        api_key="TEST_ONLY_NON_PROVIDER_SECRET",
        data_sources=_sources(),
        risk_events=load_risk_events(),
        generated_at=NOW,
        http_post_json=openai,
    )

    assert result.report.passed
    call = local.calls[0]
    system, user = call.payload["messages"]
    openai_system, openai_user = openai.payloads[0]["input"]
    assert sha256(LOCAL_DECISION_RULES.encode("utf-8")).hexdigest() == RULES_SHA256
    assert system == {
        "role": "system",
        "content": openai_system["content"] + LOCAL_DECISION_RULES,
    }
    assert user == openai_user
    assert call.url == "http://127.0.0.1:8080/v1/chat/completions"
    assert call.timeout == 300
    assert {
        key: value
        for key, value in call.payload.items()
        if key not in {"messages", "response_format"}
    } == {
        "model": GLIMMER,
        "reasoning_effort": "low",
        "temperature": 1.0,
        "top_p": 0.95,
        "top_k": 64,
        "max_tokens": 5000,
    }


def test_local_response_format_has_sorted_keys_and_registered_ids() -> None:
    # The service writes the fields in schema order; the offline test ran with sorted keys.
    local = _Local([_chat()])

    _ask(local)

    response_format = local.calls[0].payload["response_format"]
    ids = [rule.event_id for rule in load_risk_events().event_rules]
    expected = openai_llm_claim_response_format(ids)
    assert response_format["type"] == "json_schema"
    assert set(response_format["json_schema"]) == {"name", "strict", "schema"}
    assert response_format["json_schema"]["name"] == expected["name"]
    assert response_format["json_schema"]["strict"] is True
    schema = response_format["json_schema"]["schema"]
    assert schema == expected["schema"]
    assert json.dumps(schema) == json.dumps(expected["schema"], sort_keys=True)


def test_local_headers_name_the_client_and_carry_no_credentials() -> None:
    local = _Local([_chat()])

    _ask(local)

    headers = {key.lower(): value for key, value in local.calls[0].headers.items()}
    assert headers["x-client-name"] == "aits-daily-precheck"
    assert headers["user-agent"] == "aits-daily-precheck"
    assert headers["x-request-priority"] == "5"
    assert headers["content-type"] == "application/json"
    assert "authorization" not in headers


def test_openai_requests_are_byte_identical_to_before() -> None:
    openai = _OpenAI()

    for risk_events in (None, _one_rule()):
        run_openai_claim_precheck(
            _packet(),
            api_key="TEST_ONLY_NON_PROVIDER_SECRET",
            data_sources=_sources(),
            risk_events=risk_events,
            generated_at=NOW,
            http_post_json=openai,
        )

    assert [_digest(payload) for payload in openai.payloads] == [
        OPENAI_PLAIN_SHA256,
        OPENAI_REGISTERED_SHA256,
    ]


# --- one item --------------------------------------------------------------------------------


def test_a_good_answer_becomes_a_local_record() -> None:
    result = _ask(_Local([_chat(ACTIVE)]))

    assert (result.attempts, result.service_unavailable) == (1, False)
    assert result.cache_status == "DISABLED"
    record = result.report.records[0]
    assert (record.llm_provider, record.model) == ("local", GLIMMER)
    assert record.reasoning_effort == "low"
    assert record.prompt_version == LOCAL_LLM_PROMPT_VERSION == "llm_claim_precheck_v3_local"
    assert (record.request_id, record.response_id) == ("chatcmpl-test", "chatcmpl-test")
    assert record.client_request_id
    assert record.request_timestamp == NOW
    assert record.output_checksum_sha256 == sha256(json.dumps(ACTIVE).encode()).hexdigest()
    assert record.source_permission.source_id == "official_bis_federal_register_notices"
    assert record.notes == "test"
    assert [issue.code for issue in result.report.issues] == [
        "high_impact_llm_claim_requires_human_confirmation"
    ]


def test_an_irrelevant_answer_passes_without_issues() -> None:
    result = _ask(_Local([_chat()]))

    assert result.report.status == "PASS"
    assert result.report.records[0].claim_count == 1


_MISSING_FIELD = copy.deepcopy(IRRELEVANT)
del _MISSING_FIELD["claims"][0]["risk_event_candidate"]["level_candidate"]
BAD_ANSWERS = {
    "not_json": _chat("我认为这条无关。"),
    "missing_field": _chat(_MISSING_FIELD),
    "empty": _chat("  "),
    "none": _chat(None),
    "truncated": _chat(finish="length"),
    "unregistered_id": _chat(
        _output(_claim("candidate", "L2", ("made_up_event",), "manual_review"))
    ),
    "one_of_two_ids_unregistered": _chat(
        _output(_claim("candidate", "L2", (CHIP, "made_up_event"), "manual_review"))
    ),
    "no_choices": OpenAIJsonResponse(200, {}, {"choices": []}),
    "error_body": OpenAIJsonResponse(200, {}, {"error": {"message": "x"}}),
}


@pytest.mark.parametrize("bad", list(BAD_ANSWERS))
def test_a_bad_answer_is_asked_again_at_once(bad: str, waits: list[float]) -> None:
    local = _Local([BAD_ANSWERS[bad], _chat(ACTIVE)])

    result = _ask(local)

    assert result.report.passed
    assert (result.attempts, len(local.calls), waits) == (2, 2, [])
    codes = [issue.code for issue in result.report.issues]
    assert codes[0] == "local_llm_retry_succeeded"
    assert result.report.issues[0].severity == "WARNING"


@pytest.mark.parametrize("bad", list(BAD_ANSWERS))
def test_two_bad_answers_fail_the_item_but_not_the_service(bad: str, waits: list[float]) -> None:
    local = _Local([BAD_ANSWERS[bad], BAD_ANSWERS[bad], _chat()])

    result = _ask(local)

    assert not result.report.passed
    assert result.report.records == ()
    assert (len(local.calls), result.attempts, waits) == (2, 2, [])
    assert result.service_unavailable is False
    issue = result.report.issues[-1]
    assert issue.code == "local_llm_output_invalid"
    assert issue.message
    attempts = issue.diagnostics["attempts"]
    assert [attempt["attempt"] for attempt in attempts] == [1, 2]
    assert [attempt["http_status"] for attempt in attempts] == [200, 200]


@pytest.mark.parametrize("step", [_refused(), _http_error(503), _http_error(429)])
def test_a_service_that_is_coming_back_is_asked_again_after_60_seconds(
    step: Any, waits: list[float]
) -> None:
    result = _ask(_Local([step, _chat()]))

    assert result.report.passed
    assert (result.attempts, waits) == (2, [60.0])


@pytest.mark.parametrize("step", [_refused(), _http_error(503), _http_error(429)])
def test_a_service_that_stays_down_is_unavailable(step: Any, waits: list[float]) -> None:
    result = _ask(_Local([step, step, _chat()]))

    assert not result.report.passed
    assert (result.attempts, waits, result.service_unavailable) == (2, [60.0], True)
    assert result.report.issues[-1].code == "local_llm_request_failed"
    attempts = result.report.issues[-1].diagnostics["attempts"]
    assert [attempt.get("retry_wait_seconds") for attempt in attempts] == [60.0, None]


@pytest.mark.parametrize(
    "step",
    [
        requests.ReadTimeout("read timed out"),
        TimeoutError("timed out"),
        _http_error(400),
        _http_error(403),
        _http_error(404),
        _http_error(500),
        _http_error(504),
    ],
)
def test_timeouts_and_other_errors_are_not_retried(step: Any, waits: list[float]) -> None:
    local = _Local([step, _chat()])

    result = _ask(local)

    assert not result.report.passed
    assert (len(local.calls), result.attempts, waits) == (1, 1, [])
    assert result.service_unavailable is True
    assert result.report.issues[-1].code == "local_llm_request_failed"


def test_a_502_is_retried_at_once_and_stays_with_the_item(waits: list[float]) -> None:
    # CLIENTS.md: 502 also means that the answer did not match the JSON format.
    assert _ask(_Local([_http_error(502), _chat()])).report.passed

    result = _ask(_Local([_http_error(502), _http_error(502), _chat()]))

    assert not result.report.passed
    assert (result.attempts, waits, result.service_unavailable) == (2, [], False)


def test_max_attempts_one_never_retries(waits: list[float]) -> None:
    local = _Local([BAD_ANSWERS["not_json"], _chat()])

    result = _ask(local, settings=_settings(max_attempts=1))

    assert not result.report.passed
    assert (len(local.calls), waits) == (1, [])


@pytest.mark.parametrize("case", ["permission", "cache_permission", "no_rules"])
def test_nothing_is_sent_when_the_input_may_not_be_used(case: str, tmp_path: Path) -> None:
    local = _Local([_chat()])

    result = _ask(
        local,
        sources=_sources(external=case != "permission", cache=case != "cache_permission"),
        risk_events=(
            load_risk_events().model_copy(update={"event_rules": []})
            if case == "no_rules"
            else None
        ),
        cache_dir=tmp_path / "cache",
    )

    assert local.calls == []
    assert result.attempts == 0
    assert [issue.code for issue in result.report.issues] == [
        {
            "permission": "llm_precheck_permission_denied",
            "cache_permission": "llm_precheck_cache_permission_denied",
            "no_rules": "llm_precheck_registered_risk_ids_empty",
        }[case]
    ]


# --- cache and archive -----------------------------------------------------------------------


def _archive_files(cache_dir: Path) -> list[Path]:
    return sorted((cache_dir / "archive").rglob("*.json"))


def test_the_same_question_is_answered_from_the_cache_for_24_hours(tmp_path: Path) -> None:
    local = _Local([_chat(ACTIVE), _chat(IRRELEVANT)])

    first = _ask(local, cache_dir=tmp_path)
    second = _ask(local, cache_dir=tmp_path, now=NOW + timedelta(hours=5, minutes=30))

    assert len(local.calls) == 1
    assert (first.cache_status, second.cache_status) == ("MISS", "HIT")
    assert (first.attempts, second.attempts) == (1, 0)
    a, b = first.report.records[0], second.report.records[0]
    assert b.claims == a.claims
    assert b.cache_status == "HIT"
    assert b.request_timestamp == NOW
    assert (b.request_id, b.client_request_id) == (a.request_id, a.client_request_id)
    assert (b.input_checksum_sha256, b.output_checksum_sha256, b.cache_key) == (
        a.input_checksum_sha256,
        a.output_checksum_sha256,
        a.cache_key,
    )
    assert Path(a.cache_path).is_file()
    entry = json.loads(Path(a.cache_path).read_text(encoding="utf-8"))
    assert (entry["provider"], entry["api_family"]) == ("local", "chat_completions")
    assert entry["cache_key"] == a.cache_key

    third = _ask(local, cache_dir=tmp_path, now=NOW + timedelta(hours=25))

    assert len(local.calls) == 2
    assert (third.cache_status, third.attempts) == ("EXPIRED", 1)


def test_changed_settings_do_not_reuse_the_cache(tmp_path: Path) -> None:
    local = _Local([_chat(), _chat()])

    _ask(local, cache_dir=tmp_path)
    _ask(local, cache_dir=tmp_path, settings=_settings(temperature=0.5))

    assert len(local.calls) == 2


def test_an_unusable_cache_entry_is_asked_again(tmp_path: Path) -> None:
    local = _Local([_chat(), _chat(ACTIVE)])
    path = Path(_ask(local, cache_dir=tmp_path).report.records[0].cache_path)
    entry = json.loads(path.read_text(encoding="utf-8"))
    entry["response"]["body"]["choices"][0]["message"]["content"] = "坏掉的"
    path.write_bytes(json.dumps(entry, ensure_ascii=False).encode("utf-8"))

    result = _ask(local, cache_dir=tmp_path)

    assert len(local.calls) == 2
    assert result.report.records[0].claims[0].claim_type == "risk_event"
    assert result.report.records[0].cache_status == "MISS"


def test_every_attempt_is_archived_and_only_good_answers_are_cached(tmp_path: Path) -> None:
    _ask(_Local([_chat("坏"), _chat("坏")]), cache_dir=tmp_path)

    assert list(tmp_path.glob("*.json")) == []
    files = _archive_files(tmp_path)
    assert [f.parent.relative_to(tmp_path).as_posix() for f in files] == [
        "archive/local/chat_completions/2026-12-23"
    ]
    entry = json.loads(files[0].read_text(encoding="utf-8"))
    assert entry["request"]["payload"]["model"] == GLIMMER
    assert [a["http_status"] for a in entry["attempts"]] == [200, 200]
    assert [a["response_body"]["choices"][0]["message"]["content"] for a in entry["attempts"]] == [
        "坏",
        "坏",
    ]

    _ask(_Local([_refused(), _refused()]), cache_dir=tmp_path, now=NOW + timedelta(minutes=1))

    down = json.loads(_archive_files(tmp_path)[-1].read_text(encoding="utf-8"))
    assert down["response"] is None
    assert len(down["attempts"]) == 2
    assert list(tmp_path.glob("*.json")) == []


# --- the real HTTP client --------------------------------------------------------------------


@pytest.fixture
def server() -> Iterator[SimpleNamespace]:
    state = SimpleNamespace(body=b"{}", requests=[], url="")

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            raw = self.rfile.read(int(self.headers["Content-Length"]))
            state.requests.append((self.path, dict(self.headers.items()), json.loads(raw)))
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(state.body)))
            self.end_headers()
            self.wfile.write(state.body)

        def log_message(self, format: str, *args: Any) -> None:
            return

    httpd = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    state.url = f"http://127.0.0.1:{httpd.server_port}/v1/chat/completions"
    try:
        yield state
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join()


def _ask_server(url: str) -> LocalClaimPrecheckResult:
    return run_local_claim_precheck(
        _packet(),
        settings=_settings(endpoint=url, timeout_seconds=10),
        risk_events=load_risk_events(),
        data_sources=_sources(),
        generated_at=NOW,
    )


def test_the_default_client_reaches_loopback_past_a_proxy_setting(
    server: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in ("HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"):
        monkeypatch.setenv(name, "http://127.0.0.1:9")
    for name in ("NO_PROXY", "no_proxy"):
        monkeypatch.delenv(name, raising=False)
    server.body = json.dumps(_chat(ACTIVE).body, ensure_ascii=False).encode("utf-8")

    result = _ask_server(server.url)

    assert result.report.passed, result.report.issues
    path, headers, payload = server.requests[0]
    assert path == "/v1/chat/completions"
    assert headers["X-Client-Name"] == "aits-daily-precheck"
    assert payload["model"] == GLIMMER
    assert "判断步骤" in payload["messages"][0]["content"]


@pytest.mark.parametrize("body", [b"<html>", b"[]", b""])
def test_a_body_that_is_not_a_json_object_is_a_bad_answer(
    server: SimpleNamespace, body: bytes
) -> None:
    server.body = body

    result = _ask_server(server.url)

    assert len(server.requests) == 2
    assert result.report.issues[-1].code == "local_llm_output_invalid"
    assert result.service_unavailable is False


# --- the daily batch -------------------------------------------------------------------------


def _candidate(number: int, title: str | None = None) -> OfficialPolicyCandidate:
    return OfficialPolicyCandidate(
        candidate_id=f"official:official_bis_federal_register_notices:{number:02d}",
        as_of=AS_OF,
        source_id="official_bis_federal_register_notices",
        provider="Federal Register API / BIS notices",
        source_type="primary_source",
        source_name="Federal Register API / BIS notices",
        source_url=f"https://www.federalregister.gov/d/2026-{number:05d}",
        source_title=title or f"notice {number}",
        published_at=date(2026, 12, 21),
        captured_at=AS_OF,
        matched_topics=("export_controls",),
        matched_risk_ids=(CHIP,),
        affected_tickers=("NVDA",),
        affected_nodes=("export_controls",),
        evidence_grade_floor="A",
        review_status="pending_review",
        review_questions=("是否已经生效？",),
        raw_payload_path=Path("raw.json"),
        raw_payload_sha256="c" * 64,
        row_count=1,
    )


def _batch(
    local: _Local,
    openai: Callable[..., OpenAIJsonResponse],
    *,
    count: int = 4,
    candidates: tuple[OfficialPolicyCandidate, ...] | None = None,
    local_first: LocalFirstProfile | None | str = "daily",
    api_key: str = "TEST_ONLY_NON_PROVIDER_SECRET",
    max_candidates: int | None = None,
    sources: DataSourcesConfig | None = None,
    cache_dir: Path | None = None,
    visibility_cutoff: datetime = NOW,
) -> RiskEventPreReviewImportReport:
    return run_openai_risk_event_prereview_for_official_candidates(
        candidates or tuple(_candidate(number) for number in range(1, count + 1)),
        api_key=api_key,
        data_sources=sources or _sources(),
        risk_events=load_risk_events(),
        as_of=AS_OF,
        model="gpt-5.5",
        reasoning_effort="medium",
        openai_cache_dir=cache_dir,
        generated_at=NOW,
        request_visibility_cutoff=visibility_cutoff,
        http_post_json=openai,
        max_candidates=max_candidates,
        max_concurrency=4,
        local_first=_settings() if isinstance(local_first, str) else local_first,
        local_http_post_json=local,
    )


def _codes(report: RiskEventPreReviewImportReport) -> list[str]:
    return [issue.code for issue in report.issues]


def _by_title(answers: dict[str, Any], default: Any) -> Callable[[dict[str, Any]], Any]:
    return lambda user: answers.get(user["source_title"], default)


def test_all_items_answered_locally_never_reach_openai() -> None:
    local = _Local(_by_title({"notice 2": _chat(ACTIVE)}, _chat()))
    openai = _OpenAI()

    report = _batch(local, openai)

    assert openai.payloads == []
    assert local.titles == ["notice 1", "notice 2", "notice 3", "notice 4"]
    assert report.passed
    assert report.source_kind == "local_first_live"
    assert (report.local_request_count, report.local_cache_hit_count) == (4, 0)
    assert (report.local_answered_count, report.openai_fallback_count) == (4, 0)
    assert report.openai_request_count == 0
    assert report.row_count == 4
    assert [(r.llm_provider, r.model, r.source_title) for r in report.records] == [
        ("local", GLIMMER, "notice 2")
    ]
    outcomes = report.candidate_outcomes
    assert [(o.source_title, o.llm_provider, o.local_attempts) for o in outcomes] == [
        ("notice 1", "local", 1),
        ("notice 2", "local", 1),
        ("notice 3", "local", 1),
        ("notice 4", "local", 1),
    ]
    verdicts = [outcome.verdict for outcome in outcomes]
    assert verdicts[0] == "无风险事件"
    assert verdicts[1] == f"active_candidate/L2/{CHIP}"
    assert all(outcome.local_failure == "" for outcome in outcomes)
    assert not any(code.startswith("local_llm") for code in _codes(report))


def test_only_the_item_with_bad_answers_goes_to_openai() -> None:
    local = _Local(_by_title({"notice 2": _chat("坏")}, _chat()))
    openai = _OpenAI(ACTIVE)

    report = _batch(local, openai)

    assert report.passed
    assert local.titles == ["notice 1", "notice 2", "notice 2", "notice 3", "notice 4"]
    assert openai.titles == ["notice 2"]
    assert openai.payloads[0]["model"] == "gpt-5.5"
    assert "判断步骤" not in openai.payloads[0]["input"][0]["content"]
    assert [(r.llm_provider, r.model, r.prompt_version) for r in report.records] == [
        ("openai", "gpt-5.5", "llm_claim_precheck_v2")
    ]
    assert (report.local_request_count, report.openai_request_count) == (5, 1)
    assert (report.local_answered_count, report.openai_fallback_count) == (3, 1)
    fallback = [i for i in report.issues if i.code == "local_llm_fallback_to_openai"]
    assert len(fallback) == 1
    assert fallback[0].severity == "WARNING"
    assert "local_llm_output_invalid" in fallback[0].message
    assert len(fallback[0].diagnostics["attempts"]) == 2
    assert "local_llm_unavailable_rest_to_openai" not in _codes(report)
    outcome = report.candidate_outcomes[1]
    assert (outcome.llm_provider, outcome.model, outcome.local_attempts) == ("openai", "gpt-5.5", 2)
    assert outcome.local_failure
    assert outcome.verdict == f"active_candidate/L2/{CHIP}"


def test_a_dead_service_is_asked_for_one_item_only(waits: list[float]) -> None:
    local = _Local(lambda _user: _refused())
    openai = _OpenAI()

    report = _batch(local, openai)

    assert report.passed
    assert local.titles == ["notice 1", "notice 1"]
    assert waits == [60.0]
    assert sorted(openai.titles) == ["notice 1", "notice 2", "notice 3", "notice 4"]
    assert (report.local_answered_count, report.openai_fallback_count) == (0, 4)
    codes = _codes(report)
    assert codes.count("local_llm_fallback_to_openai") == 1
    assert codes.count("local_llm_unavailable_rest_to_openai") == 1
    rest = next(i for i in report.issues if i.code == "local_llm_unavailable_rest_to_openai")
    assert "3 条" in rest.message
    assert [o.local_attempts for o in report.candidate_outcomes] == [2, 0, 0, 0]
    assert all(o.local_failure for o in report.candidate_outcomes)
    assert [o.source_title for o in report.candidate_outcomes] == [
        "notice 1",
        "notice 2",
        "notice 3",
        "notice 4",
    ]


def test_the_openai_backup_keeps_its_four_requests_at_once() -> None:
    openai = _OpenAI()
    together = threading.Barrier(4, timeout=20)

    def post(*args: Any) -> OpenAIJsonResponse:
        together.wait()
        return openai(*args)

    report = _batch(_Local(lambda _user: _http_error(404)), post)

    assert report.passed
    assert len(openai.payloads) == 4


def test_a_service_that_dies_half_way_keeps_the_answers_it_gave() -> None:
    local = _Local(_by_title({"notice 3": requests.ReadTimeout("slow")}, _chat(ACTIVE)))
    openai = _OpenAI()

    report = _batch(local, openai)

    assert report.passed
    assert local.titles == ["notice 1", "notice 2", "notice 3"]
    assert sorted(openai.titles) == ["notice 3", "notice 4"]
    assert [r.source_title for r in report.records] == ["notice 1", "notice 2"]
    assert {r.llm_provider for r in report.records} == {"local"}


def test_the_last_item_failing_leaves_nothing_to_skip() -> None:
    local = _Local(_by_title({"notice 4": _refused()}, _chat()))

    report = _batch(local, _OpenAI())

    assert report.passed
    assert "local_llm_unavailable_rest_to_openai" not in _codes(report)


def test_the_batch_fails_only_when_both_models_fail() -> None:
    local = _Local(_by_title({"notice 2": _chat("坏")}, _chat(ACTIVE)))

    report = _batch(local, _OpenAI(status=400))

    assert not report.passed
    assert report.records == ()
    assert "openai_responses_api_error" in _codes(report)
    assert "local_llm_fallback_to_openai" in _codes(report)
    failed = [o for o in report.candidate_outcomes if o.verdict == "失败"]
    assert [o.source_title for o in failed] == ["notice 2"]
    with pytest.raises(ValueError, match="存在错误"):
        write_risk_event_prereview_queue(report, Path("never_written.json"))


def test_the_candidate_limit_and_order_hold_for_the_local_model() -> None:
    local = _Local(lambda _user: _chat())

    report = _batch(local, _OpenAI(), count=6, max_candidates=2)

    assert local.titles == ["notice 1", "notice 2"]
    assert "risk_event_prereview_candidate_limit_applied" in _codes(report)
    assert len(report.candidate_outcomes) == 2


def test_duplicate_candidates_are_still_reported() -> None:
    twice = (_candidate(1), _candidate(1))

    report = _batch(_Local(lambda _user: _chat(ACTIVE)), _OpenAI(), candidates=twice)

    assert "duplicate_prereview_precheck_id" in _codes(report)
    assert not report.passed


def test_the_visibility_cutoff_also_stops_local_records() -> None:
    report = _batch(
        _Local(lambda _user: _chat(ACTIVE)),
        _OpenAI(),
        count=1,
        visibility_cutoff=NOW - timedelta(hours=1),
    )

    assert not report.passed
    assert "risk_event_prereview_request_after_visibility_cutoff" in _codes(report)


def test_a_source_that_may_not_be_sent_stops_the_batch_as_before() -> None:
    local = _Local(lambda _user: _chat())
    openai = _OpenAI()

    report = _batch(local, openai, count=2, sources=_sources(external=False))

    assert not report.passed
    assert (local.calls, openai.payloads) == ([], [])
    assert "llm_precheck_permission_denied" in _codes(report)


def test_a_rerun_the_same_day_repeats_the_local_verdicts(tmp_path: Path) -> None:
    answers = iter([_chat(ACTIVE), _chat(), _chat(), _chat(ACTIVE)])
    local = _Local(lambda _user: next(answers))

    first = _batch(local, _OpenAI(), count=2, cache_dir=tmp_path)
    second = _batch(local, _OpenAI(), count=2, cache_dir=tmp_path)

    assert len(local.calls) == 2
    assert (second.local_request_count, second.local_cache_hit_count) == (0, 2)
    assert [o.verdict for o in second.candidate_outcomes] == [
        o.verdict for o in first.candidate_outcomes
    ]


@pytest.mark.parametrize("off", ["none", "disabled"])
def test_without_local_first_nothing_changes(off: str, tmp_path: Path) -> None:
    local = _Local(lambda _user: _chat())
    openai = _OpenAI(ACTIVE)

    report = _batch(
        local, openai, count=2, local_first=None if off == "none" else _settings(enabled=False)
    )
    queue = write_risk_event_prereview_queue(report, tmp_path / "queue.json", generated_at=NOW)
    payload = json.loads(queue.read_text(encoding="utf-8"))

    assert local.calls == []
    assert len(openai.payloads) == 2
    assert report.source_kind == "openai_live"
    assert report.candidate_outcomes == ()
    assert "candidate_outcomes" not in payload
    assert not any(key.startswith("local_") for key in payload)
    markdown = render_risk_event_prereview_import_report(report)
    assert markdown.startswith("# 风险事件 OpenAI 预审报告\n")
    assert "本地模型" not in markdown


# --- queue, reports, formal assessment -------------------------------------------------------


def _mixed(tmp_path: Path) -> tuple[RiskEventPreReviewImportReport, Path]:
    local = _Local(_by_title({"notice 1": _chat("坏"), "notice 3": _chat()}, _chat(ACTIVE)))
    report = _batch(local, _OpenAI(ACTIVE), count=3)
    queue = write_risk_event_prereview_queue(report, tmp_path / "queue.json", generated_at=NOW)
    return report, queue


def test_the_queue_records_who_answered(tmp_path: Path) -> None:
    _, queue = _mixed(tmp_path)
    payload = json.loads(queue.read_text(encoding="utf-8"))

    assert payload["schema_version"] == "risk_event_prereview_queue.v2"
    assert payload["source_kind"] == "local_first_live"
    assert (payload["local_request_count"], payload["local_cache_hit_count"]) == (4, 0)
    assert (payload["local_answered_count"], payload["openai_fallback_count"]) == (2, 1)
    assert payload["openai_request_count"] == 1
    assert [(r["source_title"], r["llm_provider"], r["model"]) for r in payload["records"]] == [
        ("notice 1", "openai", "gpt-5.5"),
        ("notice 2", "local", GLIMMER),
    ]
    assert [o["llm_provider"] for o in payload["candidate_outcomes"]] == [
        "openai",
        "local",
        "local",
    ]
    assert set(payload["candidate_outcomes"][0]) == {
        "precheck_id",
        "source_title",
        "llm_provider",
        "model",
        "local_attempts",
        "local_failure",
        "verdict",
    }


def test_the_precheck_report_shows_each_item_and_its_model(tmp_path: Path) -> None:
    report, _ = _mixed(tmp_path)

    markdown = render_risk_event_prereview_import_report(report)

    assert markdown.startswith("# 风险事件预审报告（本地模型优先，OpenAI 备用）\n")
    assert "- 本地模型判断：2 条；改用 OpenAI：1 条" in markdown
    table = markdown.split("## 每条由谁判断", 1)[1].split("\n## ", 1)[0]
    rows = [line for line in table.splitlines() if "notice" in line]
    assert len(rows) == 3
    assert "| OpenAI | gpt-5.5 | 2 |" in rows[0]
    assert f"| 本地模型 | {GLIMMER} | 1 |" in rows[1]
    assert f"active_candidate/L2/{CHIP}" in rows[1]
    assert rows[2].rstrip().endswith("| 无风险事件 |")
    assert "local_llm_fallback_to_openai" in markdown


def test_formal_assessment_names_the_model_that_answered(tmp_path: Path) -> None:
    _, queue = _mixed(tmp_path)

    formal = build_llm_formal_assessment_report(
        queue, as_of=AS_OF, risk_events=load_risk_events(), generated_at=NOW
    )

    assert formal.passed, formal.issues
    assert formal.active_occurrence_count == 2
    names = {
        occurrence.reviewer: occurrence.evidence_sources[1].source_name
        for occurrence in formal.occurrences
    }
    assert names == {
        "llm_formal_assessment:gpt-5.5": "OpenAI gpt-5.5 risk event formal assessment",
        f"llm_formal_assessment:{GLIMMER}": f"Local {GLIMMER} risk event formal assessment",
    }
    for occurrence in formal.occurrences:
        provider = "openai" if "gpt" in occurrence.reviewer else "local"
        assert f"llm_provider={provider};" in occurrence.notes
        assert occurrence.evidence_grade == "B"
        assert occurrence.action_class == "score_eligible"
        assert occurrence.used_in_gate is False
    assert formal.attestation is not None
    assert (
        formal.attestation.checked_sources[0].source_name
        == "Local-first LLM risk_event_prereview_queue formal assessment"
    )


def test_formal_assessment_keeps_the_names_of_an_openai_queue(tmp_path: Path) -> None:
    report = _batch(_Local([]), _OpenAI(ACTIVE), count=1, local_first=None)
    queue = write_risk_event_prereview_queue(report, tmp_path / "queue.json", generated_at=NOW)
    payload = json.loads(queue.read_text(encoding="utf-8"))
    # A queue written before RISK-018 has no llm_provider.
    payload["records"][0].pop("llm_provider", None)
    queue.write_bytes(json.dumps(payload, ensure_ascii=False).encode("utf-8"))

    formal = build_llm_formal_assessment_report(
        queue, as_of=AS_OF, risk_events=load_risk_events(), generated_at=NOW
    )

    assert formal.passed
    assert (
        formal.occurrences[0].evidence_sources[1].source_name
        == "OpenAI gpt-5.5 risk event formal assessment"
    )
    assert formal.attestation is not None
    assert (
        formal.attestation.checked_sources[0].source_name
        == "OpenAI risk_event_prereview_queue formal assessment"
    )


def test_formal_assessment_still_refuses_an_imported_queue(tmp_path: Path) -> None:
    _, queue = _mixed(tmp_path)
    payload = json.loads(queue.read_text(encoding="utf-8"))
    payload["source_kind"] = "csv_import"
    queue.write_bytes(json.dumps(payload, ensure_ascii=False).encode("utf-8"))

    formal = build_llm_formal_assessment_report(
        queue, as_of=AS_OF, risk_events=load_risk_events(), generated_at=NOW
    )

    assert not formal.passed
    assert "llm_formal_assessment_requires_openai_live_queue" in {i.code for i in formal.issues}
    assert formal.occurrences == ()


def _daily_section(
    report: RiskEventPreReviewImportReport, local_first: LocalFirstProfile | None
) -> str:
    return score_daily_cli._risk_event_openai_precheck_daily_section(
        official_policy_fetch_report=SimpleNamespace(
            status="PASS", payload_count=8, candidate_count=20
        ),
        risk_event_prereview_report=report,
        official_policy_report_output=Path("official.md"),
        risk_event_openai_precheck_report_output=Path("precheck.md"),
        risk_event_prereview_queue_path=Path("queue.json"),
        llm_formal_report=None,
        risk_event_llm_formal_report_output=Path("formal.md"),
        llm_profile_id=DAILY,
        llm_formal_enabled=True,
        model="gpt-5.5",
        reasoning_effort="medium",
        timeout_seconds=120.0,
        http_client="requests",
        cache_dir=Path("cache"),
        cache_ttl_hours=24.0,
        max_candidates=10,
        request_visibility_cutoff=NOW,
        local_first=local_first,
    )


def test_the_daily_report_says_which_model_answered(tmp_path: Path) -> None:
    report, _ = _mixed(tmp_path)

    section = _daily_section(report, _settings())

    assert section.startswith("## 日报前风险事件预审（本地模型优先，OpenAI 备用）\n")
    assert f"- 本地模型：{GLIMMER}（reasoning_effort=low）" in section
    assert "- 本地模型判断：2 条；改用 OpenAI：1 条" in section
    assert "- OpenAI 备用模型：gpt-5.5" in section
    assert "- 预审状态：PASS_WITH_WARNINGS" in section


def test_the_daily_report_without_local_first_is_unchanged() -> None:
    report = _batch(_Local([]), _OpenAI(), count=1, local_first=None)

    section = _daily_section(report, None)

    assert section.startswith("## 日报前 OpenAI 风险事件预审\n")
    assert "- OpenAI 模型：gpt-5.5" in section
    assert "- OpenAI 预审状态：PASS" in section
    assert "本地模型" not in section
