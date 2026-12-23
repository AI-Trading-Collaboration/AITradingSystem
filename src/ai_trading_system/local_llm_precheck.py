from __future__ import annotations

import json
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from typing import Any
from urllib.parse import urlparse
from uuid import uuid4

import requests
from pydantic import ValidationError

from ai_trading_system.agent_request_cache import (
    AgentCachedResponse,
    AgentRequestCacheStatus,
    lookup_agent_request_cache,
    safe_response_headers,
    sha256_json,
    write_agent_request_archive_entry,
    write_agent_request_cache_entry,
)
from ai_trading_system.config import DataSourcesConfig, RiskEventsConfig
from ai_trading_system.llm_precheck import (
    DEFAULT_OPENAI_REQUEST_CACHE_TTL_SECONDS,
    HttpPostJson,
    LlmClaimPrecheckInput,
    LlmClaimPrecheckRecord,
    LlmClaimPrecheckReport,
    LlmPrecheckIssue,
    LlmPrecheckIssueSeverity,
    OpenAIClaimExtractionOutput,
    OpenAIJsonResponse,
    claim_precheck_messages,
    claim_review_warnings,
    openai_llm_claim_response_format,
    resolve_sendable_permission,
)
from ai_trading_system.llm_request_profiles import LocalFirstProfile

LOCAL_LLM_PROMPT_VERSION = "llm_claim_precheck_v3_local"
LOCAL_DECISION_RULES = (
    "\n判断步骤：\n"
    "1. 只看标题、来源和发布日期写明了什么。matched_topics、matched_risk_ids、"
    "affected_tickers、affected_nodes 是关键词自动匹配的结果，经常不对，不能当作证据。\n"
    "2. 判断：这条消息本身是不是一项政策动作，并且内容直接属于 "
    "registered_risk_events 里某一个事件的 description？\n"
    "3. 不是，或者从标题看不出来：status_candidate=irrelevant，level_candidate=none，"
    "action_class_candidate=none，risk_id_candidate=[]，这四项必须同时这样填，"
    "claim_type 填 other。\n"
    "4. 是：risk_id_candidate 填那个 event_id，level_candidate 填该事件登记的 level，"
    "action_class_candidate=manual_review，claim_type=risk_event，再选 status_candidate：\n"
    "   - active_candidate：政府已经正式发布的最终规则、命令或制裁，"
    "标题直接写明在限制 AI 芯片、半导体、半导体设备或相关制造服务。\n"
    "   - candidate：法案、提案、调查、听证、征求意见，或者看不出是否已经生效。\n"
    "   - watch：以前就有的调查或规则的后续进展，没有新的限制。\n"
    "   - resolved_candidate：明确写明限制已经撤销或终止。\n"
    "通常应判为 irrelevant 的情况：\n"
    "   - 制裁名单里的银行、能源公司、个人、普通贸易公司，除非名称本身表明它做芯片或 AI。\n"
    "   - 美国国内数据中心的选址、用地、税收、补贴、环境类法案。\n"
    "   - AI 教育、应用推广、政府用途等一般性 AI 法案。\n"
    "   - 关税豁免延期、造船海运、农业贸易、表态和新闻稿。\n"
    "confidence 是你对这个分类的把握，0 到 1。\n"
    "输出要求：只输出一个 JSON 对象，字段和取值必须完全符合给定的 schema。"
    "claim_type 只能是 risk_event、thesis_signal、catalyst、fundamental、valuation、"
    "supply_chain、macro、other 之一。每条 claim 都必须有 "
    'manual_review_status="pending_review" 和 prohibited_actions_ack=true。'
    "一条消息只写一条 claim。\n"
)
_retry_sleep: Callable[[float], None] = time.sleep


@dataclass(frozen=True)
class LocalClaimPrecheckResult:
    report: LlmClaimPrecheckReport
    attempts: int
    cache_status: AgentRequestCacheStatus
    service_unavailable: bool


def _post_json_local(
    url: str,
    headers: Mapping[str, str],
    payload: Mapping[str, Any],
    timeout_seconds: float,
) -> OpenAIJsonResponse:
    with requests.Session() as session:
        session.trust_env = False
        response = session.post(
            url,
            headers=dict(headers),
            json=payload,
            timeout=timeout_seconds,
            allow_redirects=False,
        )
        try:
            body = response.json()
        except ValueError:
            body = {}
        return OpenAIJsonResponse(
            status_code=response.status_code,
            headers=dict(response.headers.items()),
            body=body if isinstance(body, dict) else {},
        )


def _parse_answer(
    response: OpenAIJsonResponse, registered_risk_ids: set[str]
) -> tuple[str, OpenAIClaimExtractionOutput]:
    if response.status_code != 200:
        raise ValueError(f"本地模型返回 HTTP {response.status_code}。")
    choices = response.body.get("choices")
    if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict):
        raise ValueError("本地模型回答缺少 choices。")
    choice = choices[0]
    if choice.get("finish_reason") == "length":
        raise ValueError("本地模型回答被截断。")
    message = choice.get("message")
    content = message.get("content") if isinstance(message, dict) else None
    if not isinstance(content, str) or not content.strip():
        raise ValueError("本地模型回答缺少有效 content。")
    try:
        parsed = OpenAIClaimExtractionOutput.model_validate_json(content)
    except ValidationError as exc:
        # Validation errors may include the entire answer; keep it out of diagnostics.
        location = ".".join(str(part) for part in exc.errors()[0]["loc"])
        raise ValueError(f"本地模型回答未通过结构化校验（{location or 'JSON'}）。") from exc
    if any(
        risk_id not in registered_risk_ids
        for claim in parsed.claims
        for risk_id in claim.risk_event_candidate.risk_id_candidate
    ):
        raise ValueError("本地模型回答包含未登记的风险 ID。")
    return content, parsed


def run_local_claim_precheck(
    input_packet: LlmClaimPrecheckInput,
    *,
    settings: LocalFirstProfile,
    risk_events: RiskEventsConfig,
    data_sources: DataSourcesConfig | None = None,
    input_path: Path | str = Path("<memory>"),
    cache_dir: Path | str | None = None,
    cache_ttl_seconds: float = DEFAULT_OPENAI_REQUEST_CACHE_TTL_SECONDS,
    generated_at: datetime | None = None,
    http_post_json: HttpPostJson | None = None,
) -> LocalClaimPrecheckResult:
    timestamp = generated_at or datetime.now(tz=UTC)
    attempts: list[dict[str, Any]] = []
    audit_attempts: list[Mapping[str, Any]] = []
    cache_status: AgentRequestCacheStatus = "DISABLED" if cache_dir is None else "MISS"

    def diagnostics() -> dict[str, Any]:
        return {"attempts": list(attempts), "final_attempt": dict(attempts[-1]) if attempts else {}}

    def failure(code: str, message: str, *, unavailable: bool = False) -> LocalClaimPrecheckResult:
        return LocalClaimPrecheckResult(
            report=LlmClaimPrecheckReport(
                input_path=Path(input_path),
                generated_at=timestamp,
                records=(),
                issues=(
                    LlmPrecheckIssue(
                        severity=LlmPrecheckIssueSeverity.ERROR,
                        code=code,
                        message=" ".join(message.splitlines()),
                        precheck_id=input_packet.precheck_id,
                        diagnostics=diagnostics(),
                    ),
                ),
            ),
            attempts=len(attempts),
            cache_status=cache_status,
            service_unavailable=unavailable,
        )

    try:
        permission = resolve_sendable_permission(input_packet, data_sources=data_sources)
    except ValueError as exc:
        return failure("llm_precheck_permission_denied", str(exc))
    registered_risk_ids = {rule.event_id for rule in risk_events.event_rules}
    if not registered_risk_ids:
        return failure(
            "llm_precheck_registered_risk_ids_empty",
            "风险事件配置没有登记任何 event_id，已停止预审。",
        )
    if cache_dir is not None and not permission.cache_allowed:
        return failure("llm_precheck_cache_permission_denied", "来源不允许本地缓存，已停止预审。")
    if cache_dir is not None and cache_ttl_seconds <= 0:
        return failure("local_llm_cache_ttl_invalid", "本地模型请求缓存 TTL 秒数必须为正数。")

    messages = claim_precheck_messages(input_packet, permission=permission, risk_events=risk_events)
    messages[0]["content"] += LOCAL_DECISION_RULES
    response_format = openai_llm_claim_response_format(sorted(registered_risk_ids))
    # The service generates fields in schema order; offline validation used sorted keys.
    schema = json.loads(json.dumps(response_format["schema"], sort_keys=True))
    payload: dict[str, Any] = {
        "model": settings.model,
        "messages": messages,
        "reasoning_effort": settings.reasoning_effort,
        "temperature": settings.temperature,
        "top_p": settings.top_p,
        "top_k": settings.top_k,
        "max_tokens": settings.max_tokens,
        "response_format": {
            "type": "json_schema",
            "json_schema": {"name": response_format["name"], "strict": True, "schema": schema},
        },
    }
    input_checksum = sha256_json(
        {"prompt_version": LOCAL_LLM_PROMPT_VERSION, "request_payload": payload}
    )
    directory = None if cache_dir is None else Path(cache_dir)
    lookup = lookup_agent_request_cache(
        cache_dir=directory,
        provider="local",
        api_family="chat_completions",
        endpoint=settings.endpoint,
        request_payload=payload,
        input_checksum_sha256=input_checksum,
        now=timestamp,
        ttl_seconds=cache_ttl_seconds,
    )
    cache_status = lookup.status
    response: OpenAIJsonResponse | None = None
    parsed: OpenAIClaimExtractionOutput | None = None
    content = ""
    client_request_id = lookup.client_request_id or f"aits-local-precheck-{uuid4()}"
    if lookup.response is not None:
        response = OpenAIJsonResponse(
            lookup.response.status_code, lookup.response.headers, lookup.response.body
        )
        try:
            content, parsed = _parse_answer(response, registered_risk_ids)
        except ValueError:
            cache_status = "MISS"
            lookup = replace(
                lookup,
                status="MISS",
                response=None,
                request_timestamp=None,
                cache_created_at=None,
                cache_expires_at=None,
            )
            response = None
            client_request_id = f"aits-local-precheck-{uuid4()}"

    headers = {
        "Content-Type": "application/json",
        "User-Agent": "aits-daily-precheck",
        "X-Client-Name": "aits-daily-precheck",
        "X-Request-Priority": "5",
        "X-Client-Request-Id": client_request_id,
    }
    post_json = http_post_json or _post_json_local
    failure_code = "local_llm_request_failed"
    failure_reason = "本地模型请求失败。"
    unavailable = False
    if parsed is None:
        base_request_id = client_request_id
        for attempt in range(1, settings.max_attempts + 1):
            client_request_id = (
                base_request_id if attempt == 1 else f"{base_request_id}-retry-{attempt}"
            )
            headers["X-Client-Request-Id"] = client_request_id
            diagnostic: dict[str, Any] = {
                "attempt": attempt,
                "max_attempts": settings.max_attempts,
                "client_request_id": client_request_id,
                "endpoint_host": urlparse(settings.endpoint).netloc,
                "http_client": "custom" if http_post_json is not None else "requests",
                "payload_bytes": len(json.dumps(payload, ensure_ascii=False).encode("utf-8")),
                "input_checksum_sha256": input_checksum,
                "timeout_seconds": settings.timeout_seconds,
                "retryable": False,
            }
            started = time.perf_counter()
            response = None
            retryable = False
            wait = False
            failure_code = "local_llm_request_failed"
            try:
                response = post_json(settings.endpoint, headers, payload, settings.timeout_seconds)
            except (OSError, requests.RequestException) as exc:
                is_timeout = isinstance(exc, (requests.Timeout, TimeoutError))
                retryable = not is_timeout and isinstance(exc, (requests.ConnectionError, OSError))
                wait = retryable
                unavailable = True
                failure_reason = f"{type(exc).__name__}: {exc}"
                diagnostic.update(
                    exception_type=type(exc).__name__,
                    exception_reason=" ".join(str(exc).splitlines()),
                )
            else:
                diagnostic["http_status"] = response.status_code
                if response.status_code == 200:
                    try:
                        content, parsed = _parse_answer(response, registered_risk_ids)
                    except ValueError as exc:
                        failure_code = "local_llm_output_invalid"
                        failure_reason = str(exc)
                        retryable = True
                        unavailable = False
                        diagnostic.update(
                            exception_type=type(exc).__name__, exception_reason=str(exc)
                        )
                else:
                    retryable = response.status_code in {429, 502, 503}
                    wait = response.status_code in {429, 503}
                    unavailable = response.status_code != 502
                    failure_reason = f"本地模型返回 HTTP {response.status_code}。"
                    diagnostic.update(exception_type="HTTPError", exception_reason=failure_reason)
            diagnostic["elapsed_seconds"] = round(time.perf_counter() - started, 3)
            diagnostic["retryable"] = retryable and attempt < settings.max_attempts
            if diagnostic["retryable"] and wait:
                diagnostic["retry_wait_seconds"] = settings.unavailable_retry_wait_seconds
            attempts.append(diagnostic)
            audit_attempts.append(
                {
                    **diagnostic,
                    **(
                        {
                            "response_headers": safe_response_headers(response.headers),
                            "response_body": response.body,
                        }
                        if response is not None
                        else {}
                    ),
                }
            )
            if parsed is not None or not diagnostic["retryable"]:
                break
            if wait:
                _retry_sleep(settings.unavailable_retry_wait_seconds)

    output_checksum = sha256(content.encode("utf-8")).hexdigest() if parsed is not None else ""
    cache_path = lookup.cache_path
    cache_created_at = lookup.cache_created_at
    cache_expires_at = lookup.cache_expires_at
    if directory is not None and attempts:
        cached_response = (
            AgentCachedResponse(response.status_code, response.headers, response.body)
            if response is not None
            else None
        )
        try:
            archive_path = write_agent_request_archive_entry(
                cache_dir=directory,
                provider="local",
                api_family="chat_completions",
                cache_key=lookup.cache_key,
                endpoint=settings.endpoint,
                request_headers=headers,
                request_payload=payload,
                response=cached_response,
                input_checksum_sha256=input_checksum,
                output_checksum_sha256=output_checksum,
                precheck_id=input_packet.precheck_id,
                client_name="custom" if http_post_json is not None else "requests",
                timeout_seconds=settings.timeout_seconds,
                client_request_id=client_request_id,
                timestamp=timestamp,
                diagnostics=diagnostics(),
                audit_attempts=tuple(audit_attempts),
            )
            if parsed is not None and cached_response is not None:
                cache_expires_at = timestamp + timedelta(seconds=cache_ttl_seconds)
                cache_created_at = timestamp
                cache_path = write_agent_request_cache_entry(
                    cache_dir=directory,
                    provider="local",
                    api_family="chat_completions",
                    cache_key=lookup.cache_key,
                    endpoint=settings.endpoint,
                    request_headers=headers,
                    request_payload=payload,
                    response=cached_response,
                    input_checksum_sha256=input_checksum,
                    output_checksum_sha256=output_checksum,
                    precheck_id=input_packet.precheck_id,
                    client_name="custom" if http_post_json is not None else "requests",
                    timeout_seconds=settings.timeout_seconds,
                    client_request_id=client_request_id,
                    timestamp=timestamp,
                    expires_at=cache_expires_at,
                    archive_path=archive_path,
                    diagnostics=diagnostics(),
                    audit_attempts=tuple(audit_attempts),
                )
        except OSError as exc:
            return failure(
                "local_llm_archive_write_failed", f"本地模型请求归档或缓存写入失败：{exc}"
            )
    if parsed is None or response is None:
        return failure(failure_code, failure_reason, unavailable=unavailable)

    response_id = str(response.body.get("id") or "")
    record = LlmClaimPrecheckRecord(
        precheck_id=input_packet.precheck_id,
        source_url=input_packet.source_url,
        source_name=input_packet.source_name,
        source_title=input_packet.source_title,
        published_at=input_packet.published_at,
        captured_at=input_packet.captured_at,
        source_permission=permission,
        llm_provider="local",
        model=settings.model,
        reasoning_effort=settings.reasoning_effort,
        prompt_version=LOCAL_LLM_PROMPT_VERSION,
        request_id=response_id or client_request_id,
        response_id=response_id,
        client_request_id=client_request_id,
        request_timestamp=lookup.request_timestamp or timestamp,
        input_checksum_sha256=input_checksum,
        output_checksum_sha256=output_checksum,
        cache_status=cache_status,
        cache_key=lookup.cache_key,
        cache_path="" if cache_path is None else str(cache_path),
        cache_created_at=cache_created_at,
        cache_expires_at=cache_expires_at,
        claim_count=len(parsed.claims),
        overall_summary_zh=parsed.overall_summary_zh,
        claims=parsed.claims,
        notes=input_packet.notes,
    )
    issues: list[LlmPrecheckIssue] = []
    if len(attempts) > 1:
        issues.append(
            LlmPrecheckIssue(
                severity=LlmPrecheckIssueSeverity.WARNING,
                code="local_llm_retry_succeeded",
                message=f"本地模型在第 {len(attempts)} 次尝试成功。",
                precheck_id=input_packet.precheck_id,
                diagnostics=diagnostics(),
            )
        )
    issues.extend(claim_review_warnings(record))
    return LocalClaimPrecheckResult(
        report=LlmClaimPrecheckReport(
            input_path=Path(input_path),
            generated_at=timestamp,
            records=(record,),
            issues=tuple(issues),
        ),
        attempts=len(attempts),
        cache_status=cache_status,
        service_unavailable=False,
    )
