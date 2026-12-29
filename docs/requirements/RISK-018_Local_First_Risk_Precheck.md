# RISK-018：日报风险预审先用本机的本地模型，OpenAI 作备用

状态：BASELINE_DONE（2026-12-29）：已上线，生产上核过；满 20 个日报运行日后复查本地模型的判断。`production_effect=none`；`broker_action=none`。

关联：LLM-005（日报预审 profile）、RISK-012（未登记 ID 整批停写）、RISK-017（只让模型选已登记的风险 ID）、DATA-035（OpenAI 重试前先等）；任务记录 `tasks/RISK-018.yaml`。

## 1. Owner decision

- `owner_decision:RISK-018:2026-12-23:local_first_precheck`：Baker 2026-12-23 16:02 JST 在线程「评估用本地模型替换日报 OpenAI 预审」的卡片「选日报的风险预审用哪个模型」上选「本地优先，OpenAI 备用」（推荐项）。卡片写明：选它就是同意写需求、改代码并发布；换日报发布包那一步另外请 Baker 授权。没有选的两项：「OpenAI 优先，本地备用」「不改，继续只用 OpenAI」。
- 卡片上写给 Baker 的代价：漏掉 3 条 gpt-5.5 标过的贸易和出口消息；中午占用显卡 1 到 2 分钟；OpenAI 密钥仍要保留。

## 2. 背景

- 日报的 `score_daily` 每天把优先级最高的 10 条官方政策消息（只有标题、来源、日期和元数据）发给 OpenAI（gpt-5.5，reasoning medium）预审，结果写进预审队列，再由 LLM 正式评估写成风险事件，进 `policy_geopolitics` 分。一天约 0.42 美元，一个月约 9 美元。
- 连不上 OpenAI 时整天没有日报：as_of 2026-11-10 和 2026-11-12 两天就是这样丢的（DATA-035）。
- Baker 的电脑上有一个常驻的本地模型服务 `http://127.0.0.1:8080`（OpenAI 兼容的 chat completions，同一时间只处理一个请求，用法在那台电脑的 `D:\Work\LocalModelService\CLIENTS.md`）。
- 2026-12-23 用 71 条存档的官方消息做了离线对比（36 条调提示词用，35 条验收用，验收的每条跑 3 遍），对照是 gpt-5.5 当时的回答。「标出」指给出了已登记的风险事件编号：

| 验收的 35 条 | Glimmer 新提示词 low | Glimmer 新提示词 medium | Qwen Flash-Next 新提示词 low |
|---|---|---|---|
| gpt-5.5 从没标过的 23 条，69 次里多标 | 0 次 | 0 次 | 0 次 |
| gpt-5.5 每次都标的 9 条，3 遍里至少 2 遍标出 | 5 条 | 2 条 | 0 条 |
| 3 遍结论完全一致 | 30 条 | 31 条 | 33 条 |
| 格式不合格 | 0 次 | 0 次 | 9 次，重试后合格 |
| 每条耗时中位数 | 7.1 秒 | 9.5 秒 | 9.1 秒 |

- 按现行请求格式（RISK-017 以后）存档的 30 条里，gpt-5.5 每次都标的 4 条，Glimmer 新提示词 low 全部标出；从没标过的 25 条一条也没多标；另 1 条 gpt-5.5 自己时标时不标。
- 用旧提示词时两个本地模型都标得太多（gpt-5.5 从没标过的 46 条里，Glimmer 标 12 条，Flash-Next 标 24 条），所以提示词必须一起换。
- 现在的结论：用 Glimmer（`muse-glimmer-1.5-30b-uncensored-iq4_xs`）、新提示词、思考强度 low。

## 3. 做法

### A. 请求 profile（`config/llm_request_profiles.yaml`、`llm_request_profiles.py`）

- 日报 profile `risk_event_daily_official_precheck` 加一段 `local_first`：是否启用、本机地址、模型、思考强度、采样参数、`max_tokens`、超时、尝试次数、服务不可用时的等待秒数。原来的 OpenAI 参数一个都不改，它们就是备用。配置版本改成 `llm_request_profiles_v2_local_first_2026-12-23`。
- 地址只允许本机回环地址、只允许 `http`：官方消息不会因为改错配置发到别的机器。段里写错的键直接报错。
- **关掉的办法**：`enabled` 改成 `false`，请求、队列和报告就和现在一样只用 OpenAI。
- 别的 profile 没有这一段，行为不变。

### B. 本地请求（新模块 `local_llm_precheck.py`）

- 一次处理一条消息，内容和现在发给 OpenAI 的一样（同一个系统提示词、同一份来源 JSON、同一份已登记的风险事件清单），系统提示词后面接新的判断规则 `LOCAL_DECISION_RULES`，提示词版本 `llm_claim_precheck_v3_local`。规则原文以离线验收时用的那一份为准，测试钉住它的 sha256。
- 回答格式用同一份 JSON schema。schema 的键按字母排序后再发：本地服务按 schema 的顺序逐个字段生成，离线测试时发的就是排序后的 schema，顺序不同，模型先写结论还是先写理由就不同。
- 回答要通过和 OpenAI 回答同一个校验（字段、取值、`pending_review`），风险 ID 必须是已登记的；被截断的回答不算。
- 什么时候重试、什么时候改用 OpenAI：

| 情况 | 处理 |
|---|---|
| 回答不能用（格式不对、空、被截断、编了风险 ID），或 HTTP 502 | 马上再问一次；还不行，只有这一条改用 OpenAI |
| 连不上，或 HTTP 429、503（排队满、正在加载或恢复） | 等 60 秒再问一次；还不行，这一条和后面的都改用 OpenAI |
| 超时（300 秒），或 HTTP 400、403、404、500、504 | 不重试；这一条和后面的都改用 OpenAI |

- 请求和回答照旧归档，回答缓存 24 小时，和 OpenAI 的分开放（`provider=local`）；没通过校验的回答只归档，不进缓存。请求里没有任何密钥，也不走代理。

### C. 日报预审（`risk_event_prereview.py`、`score_daily.py`）

- 先按优先级一条一条问本地模型，再把没有得到可用结果的条目交给现在的 OpenAI 流程（请求内容、并发、重试等待都不变）。一条消息只采用一个模型的结论，不混合。
- 只有某一条两边都失败时，预审才 FAIL，日报停下，不写队列。
- 队列的 `source_kind` 记为 `local_first_live`，每条记录写明 `llm_provider`（`local` 或 `openai`）和模型；队列和预审报告另列「每条由谁判断」：标题、由谁判断、本地问了几次、本地没用上的原因、判断。被判为无关的消息也在这张表里。
- 改用 OpenAI 时报告里有 WARNING：每条问过本地而没成的 `local_llm_fallback_to_openai`（带诊断），服务不可用时另有一条 `local_llm_unavailable_rest_to_openai`（写明跳过了几条）。
- 日报里的那一节改名为「日报前风险事件预审（本地模型优先，OpenAI 备用）」，写明本地判断几条、改用 OpenAI 几条。

### D. 正式评估（`risk_event_llm_formal.py`）

- 接受 `local_first_live` 队列；证据来源的名字写明是 Local 还是 OpenAI，备注里加 `llm_provider`。规则不变：证据最高 B 级，不能单独触发仓位闸门，`reviewer` 是 `llm_formal_assessment:<模型>`。

## 4. 不变的

- OpenAI 的请求内容一个字节都不变（测试钉住两种请求的 sha256），备用时用的仍是 `llm_claim_precheck_v2`、gpt-5.5、reasoning medium。
- `OPENAI_API_KEY` 仍然必需：`score-daily`、`daily-run` 和计划任务的检查都不改，缺少时照旧停下。它是备用，缺了应该当天就知道。
- 候选上限 10 条、官方来源、可见时间规则、来源的 LLM 权限和 `cache_allowed` 检查、文件名（`risk_event_prereview_openai_*.md`）、评分规则、仓位规则、历史回放。
- `aits risk-events precheck-openai`、`precheck-triaged-official-candidates`、`aits llm precheck-claims` 仍然只用 OpenAI。
- 不启动、不停止、不改本地模型服务。

## 5. 提示词治理

- 依据：第 2 节的离线对比。提示词全文、逐条结果的汇总在项目文件 `knowledge/claude/local-prereview/prompt-and-results-2026-12-23.md`，逐条输出在 Baker 的电脑上。
- 局限：gpt-5.5 不等于正确答案；它每次都标的 18 条里有 11 条只判过一次；现行格式下的正例只有 4 条。
- 有意的差别：美国国内的数据中心法案和一般性 AI 法案不标，它们不属于已登记的四种风险事件。71 条里有 7 条属于这种。
- 已知漏标的 3 条：对中国第一阶段协议执行情况的 301 调查、对阿联酋的出口优惠待遇、贸易代表关于中国施压企业的声明。
- 复查：换包后满 20 个日报运行日，从归档里取本地模型的判断逐条看一遍（标出的全看，没标的抽看），重点看出口管制和芯片关税有没有漏。之后改模型、改思考强度或改提示词，都要先重做同样的离线对比，再改配置。
- 退出：复查发现漏掉应当标出的出口管制或制裁消息，或者连续 5 个运行日有一半以上的条目要改用 OpenAI，就把 `enabled` 改回 `false`，再决定怎么改。

## 6. 验收

- 新测试 `tests/test_risk018_local_first_precheck.py`（Claude 先写，85 条）全过，覆盖第 3、4 节的每一条。
- `tests/test_llm_request_profiles.py`（版本号）、`tests/test_daily_scoring.py`（`score_daily` 把 `local_first` 传下去）各改一处；别的已有测试不改、全过；PR 套件通过。
- 换包以前，在 Baker 的电脑上用发布后的代码和真的本地服务跑一次：输入是存档的官方候选，写到临时目录，不碰生产状态。期望 10 条都由本地模型判断，格式全部合格。
- 换包后第一个交易日的日报 `score_daily` 通过，预审报告是「本地模型优先」，「每条由谁判断」列出全部条目。

## 7. 没有解决的

- `config/data_sources.yaml` 里 `openai_llm_claim_prereview` 的说明仍写着日报预审用 OpenAI（它现在是备用）。那个文件是 C 区，下次改它时顺手更正。
- 日报不再每天有 gpt-5.5 的判断，之后不能直接比较两个模型；要比就按第 5 节另跑离线对比。
- 本地模型和 OpenAI 的判断口径不同，换包那天起风险事件的数量可能变少。日报现在固定满仓（TRADING-2572），多一条生效的风险约让总分少 2 分，不改仓位。以后如果恢复按分数调仓，要先重看这一点。

## 8. 进展

- 2026-12-23：离线对比完成，Baker 选「本地优先，OpenAI 备用」；需求和验收测试写好，交 pi 实现（RISK-018-01）。
- 2026-12-23：RISK-018-01 在 17:03 JST 发布到 main（`c7473562`）。随后在 Baker 的电脑上用真的本地服务对存档候选（as_of 2026-12-22）跑了一次，结果写到临时目录：10 条都由本地模型判完，共 100.6 秒，OpenAI 0 次，第二遍 10 条全部命中缓存。
- 2026-12-24：Baker 打了建包和部署两句授权，13:38 JST 换上发布包 `20261223-c74735625`（上一个是 `20261119-8dd4001ff`）。
- 2026-12-25：换包后第一次日报（as_of 2026-12-24）12:24 JST 跑完，26 步都通过。10 条里本地模型判了 2 条，第 3 条等满 300 秒没有答完，其余按第 3 节直接用 OpenAI，共 8 条。本地服务没有停，请求也没有排队，是生成速度从平时的每秒 60 到 100 个 token 掉到 5 个以下；推断那段时间有别的程序占着显卡，是哪个程序查不出来。本地失败转 OpenAI 这条路因此在生产上核过了。
- 2026-12-29：第二次有新数据的日报（as_of 2026-12-28）12:14 JST 跑完，26 步都通过，10 条都由本地模型判完，共 72 秒，OpenAI 0 次，没有本地模型的警告。
- 下一步：满 20 个日报运行日（预计 as_of 2027-01-25）后，看这段时间本地模型判出的风险事件、超时次数和改用 OpenAI 的条数，决定要不要调整提示词或改时间。
