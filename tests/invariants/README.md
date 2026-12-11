# Invariant suite (GOV-008 zone C)

These tests guard the research guarantees G1–G4 (see `docs/requirements/GOV-008_Research_First_Governance_Refactor.md`).
They run in the normal PR suite. They live in zone C: changing or deleting a file here needs an
`Owner-Decision:` trailer (`config/gov008_ship.yaml`), so a change cannot quietly weaken a guard.

Each new test below has a **negative control**: either a deliberately defective input that must be
caught, or a recorded mutation of the guarded code that makes the test fail.

| Guarantee | What is guarded | Where |
|---|---|---|
| G1 data trusted | A failed data-quality check stops `build-features` and writes no features, and the failure stays auditable | `test_dq_gate_blocks_downstream.py` |
| G2 no look-ahead | Features at an as-of date do not change when later data changes | `test_features_do_not_look_ahead.py` |
| G2 reproducible | The run manifest records commit, `code_modified` and config content hashes | `test_run_manifest_records_provenance.py` |
| G2/G3 research bench | Every research result goes through one bench: benchmarks are the series they name, targets never use later data, every declared parameter is read, no metric is a constant, cost and timing are right, runs are reproducible, and the bench agrees with the old simulator (TRADING-2565 S3a) | `test_research_bench_invariants.py` |
| G3 trial ledger | Every research run is recorded, failed ones too, in a hash chain; trials are counted and capped; the validation window is read once per question and only for a preregistration approved on main; records hold summaries only; the deflated Sharpe ratio matches the paper's worked example; this repository's records were never changed or removed and decisions cite only recorded runs (TRADING-2565 S3b) | `test_research_ledger_invariants.py` |
| G3 standard falsification | A result counts only after it survives the standard falsification, and each check can fail: the placebo is a same-exposure random timing that a strategy knowing the next return beats every time; the bootstrap interval is zero, positive or around zero as it should be and widens with noise and with lumpy edges; leave-one-out exposes an edge earned in one year or one episode; cost and delay reruns use the bench; validation and consistency runs are always falsified and their rules read it; a rule naming a metric no run has refuses the read (TRADING-2565 S3c) | `test_research_falsify_invariants.py`; invariant 22 in `test_research_ledger_invariants.py` |
| G2/G3 vectorization and event accounting | Batch simulation preserves scalar results, random timing order and costs; losses stop the batch; descriptive events and episode lags follow hand-checked definitions; S4 settings are separate from the original fingerprint (TRADING-2565 S4c, invariants 23–27) | `test_research_vector_events_invariants.py` |
| G1/G2 signal intake | 发布滞后和缺失年龄、Ken French 首块和单位、本机内容地址、检查后才能读且拒绝漂移、汇总不泄露数据值、严格来源规格与原配置不变（TRADING-2565 S4a，不变量 28–33） | `test_research_sources_invariants.py` |
| G3 read-only segment tables | The slow-bear and long-bull tables of trial runs: holding the market itself loses nothing inside a segment, D is the compounded return difference inside the segment's months, the tables never touch a fingerprint, a metric or a gate rule, the gate's lists are the fixed rule's segments of each development window, and the plans and the probes' gate copies stay byte for byte (TRADING-2565-36, invariants 48–52) | `test_research_segment_invariants.py` |
| G1/G2 monthly long-history sources | A monthly value is used only once its month is known: month M is published on the first trading day on or after the first of month M + 1 + the release lag, used after the known lag and carried over at most one missing month, checked by hand, day by day and against later changes; specs stay strict; the bench inputs, the screen, the trial and both commands align by the rule; Shiller's sheet is read by its header cells and y.1 is October; snapshots carry the monthly sources and the check reads them by month; the approved sources (seven, ten since TRADING-2565-88 added three unemployment rates, eleven since TRADING-2565-91 added Manela's NVIX), their lags and the US market base are fixed; a monthly source may end early or start late and still checks without a gap and loads as fetched; Manela's NVIX workbook is read with the standard library by its sheet name and first-row headers, a yyyymmdd day becomes the start of its month (any day of the month since TRADING-2565-94), missing cells stay missing, and a bad workbook is refused without naming a value; a snapshot downloads it once with requests and its default headers (TRADING-2565-37, invariants 53–58; TRADING-2565-88, invariant 68; TRADING-2565-91, invariants 69–70; TRADING-2565-94, invariant 69) | `test_research_monthly_sources_invariants.py` |
| G3 P1 portfolio ruler | A fixed mix holding a reserve other than cash is judged by the portfolio ruler: a cash reserve gives every number zero, the geometric difference is exactly the reserve's own excess plus the rebalancing return, rebalancing earns on an independent reserve and loses on a correlated one, the quiet-period excess removes a constant carry and nothing else, the declines are the fixed 10% rule's of each development window, the gate changes only for reserve configurations (the timing rules stay word for word, a window the ruler does not name records no_ruler), and the plans, the probes' gate copies and the verdicts of earlier records stay as they were (TRADING-2565-39, invariants 59–63) | `test_research_portfolio_invariants.py` |
| G2/G3 Treasury from 1929 | The ten-year par bond priced from Shiller's monthly long-term rate earns its coupon and reprices on yields only: a constant yield compounds to (1 + y/12)^12 − 1 a year, each month is the par-bond move from last month's yield plus a twelfth of it, spread over the month's dates; no date sees a later month and a month without both yields is empty; `treasury_10y` is the pre-batch formula to the bit, the gate maps only it to the 1962 window and the new reserve lands on the windows the portfolio ruler names; the stand-in check's use rule and T0008's configurations are fixed before any run (TRADING-2565-40, invariants 64–67) | `test_research_shiller_treasury_invariants.py` |
| G1/G2 earnings event intake | The earnings intake stays inside QQQ's development window: a spec cannot end after 2010-12-31, and a snapshot holds only 8-K and 8-K/A rows filed from filing_start to data_end, prices from price_start to data_end and the QQQ trust's holdings documents byte for byte; every CIK must name its issuer and every request must work, or nothing is written; the id is the manifest's content address; the check fails a changed byte, a filing outside the window, a repeated accession, another form, an unparsed results 8-K time, a missing holdings document or marker and a bad price, and load_snapshot reads only a checked, unchanged snapshot; the SEC User-Agent is sent after a pause and never stored or printed (TRADING-2565-98, invariants 71–73) | `test_research_earnings_events_invariants.py` |
| G1/G2 earnings intake after 2010 | 财报事件入口只经登记的一次性窗口读 QQQ 2011 年以后：写了窗口的配置要写 `qqq_after_2010_owner_print` 和决定号、不取价格、终点在 2010 年以后；取数以前和核对时，窗口要登记成从 2011-01-03 到最新收盘、每个决定读一次的只印窗口，决定号要在 TRADING-2565 需求文档里，终点不能晚于最新检查过的 QQQ 长历史快照的最后一个收盘，不然不请求、不写、核对失败；终点以后的申报不进文件，价格源不建、不调用，一家的两个 CIK 都算、各自要对上名字；没写窗口的配置照旧，快照逐字不变；配置写明 24 家公司、TEVA、16 份持仓文件和窗口（TRADING-2565-129，不变量 74–75） | `test_research_earnings_after_2010_invariants.py` |
| G1/G2 option index intake | 纳指 100 期权策略指数的入口：规格写死三条指数和来源（BXN 取 Cboe，FRED 副本只核对；NQTRI、NQCLRI 2021-08-20 及以前取 Nasdaq、2021-08-23 起取 FRED，"." 或空值是休市日（TRADING-2567-42 更正）），日期认探查读过的四种写法，文件不是 UTF-8 时按 Windows-1252、再按 Latin-1 读（TRADING-2567-43），不外传、不给外部模型，别的形状一律拒绝；文件按表头名读，错误只说文件和行、不说格子；需求文档里有决定号、每个数据文件都下载并解析成功才写快照，方法文件失败只记下、警告；快照号是清单的内容地址；检查在全序列上判、不修，只写标签、个数、日期和 PASS/WARN/FAIL：首日晚、日期重复或乱序、非正数、单日超过 25%、超过 5 天的缺口（2001-09-10..09-17 除外）、早于 QQQ 快照结束、接缝第二段不从下一个交易日开始或接缝那天和纳指 100 全收益差超过 1.5%、改过的字节、坏的清单都失败；交易日上的休市标记、不在 QQQ 日历上的日子、基期不是 100、核对副本差超过 1e-4、缺方法文件都警告；`load_snapshot` 只读检查过、没改过的快照，按规格的日子拼两段（TRADING-2567-41，不变量 76–78） | `test_research_option_indices_invariants.py` |
| G1/G2 AI chain relations intake | AI 产业链关系检验的数据入口只经登记的只印窗口 `ai_chain_2017_2026_seen`、只为这一个决定读：规格写死窗口、决定、不外传、不给外部模型，留在窗口和回看以内，层、代码、公司、CIK 不重复，公司都是链上的一只，基准里有 SPY；取数以前和核对时，窗口要登记成 2017-01-03..2026-12-10、回看从 2016-06-01 的一次性只印窗口，没有题型、不在任何 `question_windows` 里，决定号要整个出现在 TRADING-2577 需求文档里，不然不请求、不写、核对失败；规格写明朝凪的七层 35 只、四个基准和 21 家公司的 CIK，登记表的条目照现有打印窗口抄全 `blocked_usage`。取数先问 SEC，每个 CIK 都要对上公司名（现名或曾用名）才取价格、读 `fund.json`，只请求和申报区间相交的分页；快照只有区间内的 8-K、8-K/A 和定期报告、`price_start..data_end` 的 FMP 复权收盘价（上市以前的空段跳过并记数；之后的空段、重叠日不一致或任何失败整次不写）和按字节拷的 `fund.json`；快照号是清单的内容地址；SEC 的 User-Agent 在停顿以后发，不存、不印。检查不修，只写次数、标签、首末日、最大三个日涨跌的日期和 PASS/WARN/FAIL：结果 8-K（带 2.02 的 8-K，不含 8-K/A）每家每年的次数和 2017 年起按美东时间的盘前、盘中、盘后，三次标错项目的财报，`fund_guard`（对 278/177/101，不数业绩预告和空反应）和季度缺一季的家数；同一家公司两个 CIK 下的同一份申报只数一次、只印；改过的字节、区间外、同一 CIK 下或跨两家公司重复的受理号、别的表格、未知 CIK、没有时间的结果 8-K、坏的、重复的、晚的、早的价格、未知或缺的代码、基准在 2016-12-30..`data_end` 不全都失败，一只的缺口超过 5 个工作日和 `fund_guard` 对不上警告；`load_snapshot` 只读检查过、没改过的快照（TRADING-2577-01，不变量 79–81） | `test_research_ai_chain_relations_invariants.py` |

Existing tests that already guard the same guarantees and stay in the suite (not duplicated here):

| Guarantee | Existing guard |
|---|---|
| G1 | `tests/test_data_quality.py` (schema, duplicates, freshness, suspicious values) |
| G2 PIT | `tests/test_feature_availability.py::test_feature_availability_source_check_blocks_future_available_time` |
| G2 window | `tests/test_unified_primary_research_window.py`, `tests/test_research_window_contracts.py` |
| G2 window default | `tests/test_active_window_script_guard.py::test_active_python_defaults_do_not_reintroduce_legacy_comparison_start` (2022-12-01 must not return as an active default) |
| G3 | `tests/test_trading2457_uncontaminated_selection_protocol.py`, `tests/test_research_governance_end_to_end_pack.py` |
| G4 thresholds | `tests/test_heuristic_governance.py::test_default_heuristic_governance_audit_passes` |
| G4 safety | `tests/test_production_boundary_static_scan.py`, `tests/test_scheduled_tasks.py::test_scheduled_tasks_config_registers_required_cadences_and_safety` |
| G4 broker boundary | `tests/trading_engine/test_safety_boundaries.py::test_non_trading_engine_modules_do_not_import_broker_adapters` |

## Recorded mutation evidence (2026-10-10)

| Mutation of the guarded code | Result |
|---|---|
| `DataQualityReport.passed` always true (gate removed) | `missing_required_ticker` and `non_positive_close` cases fail. `duplicate_price_key` still passes: another independent check also rejects duplicate keys, so that case is not evidence for the gate itself. |
| `_prepare_prices` ignores the as-of date (look-ahead introduced) | `test_market_features_do_not_depend_on_data_after_as_of` fails; the leak-detection control still passes. |
| `provenance_block` returns nothing (provenance dropped from the manifest) | all three manifest tests fail (`KeyError: 'config_sha256'` / `'git'`). |

## Recorded mutation evidence (2026-10-13, research bench)

Each mutation was applied to `src/ai_trading_system/research_bench/` and the bench tests were run
(`tests/invariants/test_research_bench_invariants.py`, `tests/test_research_bench.py`).

| Mutation of the bench | Tests that failed |
|---|---|
| Trade at the decision close (no one-day lag) | the timing test for delays 0, 1 and 2; the old-simulator agreement; three unit tests |
| Look-ahead check skipped | `test_lookahead_check_passes_an_honest_strategy_and_catches_a_leak` (and the parameter test, whose problems are dropped with it) |
| Parameter check skipped | `test_parameter_check_catches_a_declared_parameter_that_is_never_read` |
| `longest_drawdown_days` written as a constant | `test_every_metric_moves_when_the_returns_move`; one unit test |
| Matched benchmark ignores the strategy's average exposure | `test_constant_strategy_equals_its_matched_benchmark` |
| Cost dropped | `test_cost_is_zero_without_turnover_and_grows_with_bps`; the metric test; one unit test |
| Holdings do not drift between trades (the old simulator's constant weights) | the fixed-number simulation unit test |

## Recorded mutation evidence (2026-10-13, trial ledger)

Each mutation was applied to `src/ai_trading_system/research_bench/` and the ledger and bench tests
were run (`tests/invariants/test_research_ledger_invariants.py`, `tests/test_research_ledger.py`,
`tests/test_research_bench.py`).

| Mutation | Tests that failed |
|---|---|
| A run that fails its checks is not recorded | `test_every_run_is_recorded_including_failed_ones` |
| The chain ignores `prev_sha256` | `test_a_changed_or_removed_record_breaks_the_chain` |
| The trial cap is not enforced | `test_trials_are_counted_and_capped` |
| Strategy code is not part of the trial | `test_trials_are_counted_and_capped` |
| Approval is not checked before a validation read | `test_validation_needs_an_approved_prereg` |
| The validation window can be read twice | `test_the_validation_window_is_read_once` |
| A permit is not checked against the read register | `test_the_validation_window_is_read_once` |
| One read can run a strategy twice | `test_the_validation_window_is_read_once` |
| Validation parameters can be overridden | `test_the_validation_window_is_read_once` |
| The git-history check ignores rewritten reads | `test_history_and_admission_checks_catch_rewrites` |
| A decision may cite an unrecorded run | `test_history_and_admission_checks_catch_rewrites` |
| The deflated Sharpe ratio drops its second quantile term | `test_deflated_sharpe_matches_the_worked_example` |
| The bench opens the validation window without a permit | `test_the_validation_window_is_read_once`; one unit test |

## Recorded mutation evidence (2026-10-13, standard falsification)

Each mutation was applied to `src/ai_trading_system/research_bench/` and the falsification, ledger
and bench tests were run (`tests/invariants/test_research_falsify_invariants.py`,
`tests/invariants/test_research_ledger_invariants.py`, `tests/test_research_falsify.py`,
`tests/test_research_ledger.py`, `tests/test_research_bench.py`).

| Mutation | Tests that failed |
|---|---|
| Validation runs are not falsified | `test_validation_and_consistency_runs_always_face_the_falsification` |
| Rules ignore the falsification | `test_validation_and_consistency_runs_always_face_the_falsification` |
| Unknown rule metrics are not checked before a read | `test_validation_and_consistency_runs_always_face_the_falsification` |
| The placebo keeps the strategy's timing | `test_placebos_reorder_the_acted_targets_and_only_the_timing`; `test_a_strategy_that_knows_the_next_return_beats_every_placebo`; one unit test |
| The placebo changes the exposure | `test_placebos_reorder_the_acted_targets_and_only_the_timing`; `test_a_strategy_that_knows_the_next_return_beats_every_placebo`; one unit test |
| The bootstrap does not resample | `test_the_bootstrap_interval_is_zero_positive_or_around_zero_as_it_should_be`; one unit test |
| The bootstrap resamples single days, not blocks | `test_the_bootstrap_interval_is_zero_positive_or_around_zero_as_it_should_be`; one unit test |
| Leave-one-out removes nothing | `test_leave_one_out_exposes_an_edge_from_one_year_or_one_episode` |
| The worst leave-one-out value is the best | `test_leave_one_out_exposes_an_edge_from_one_year_or_one_episode` |
| Cost reruns ignore the cost | `test_reruns_use_the_bench_cost_and_delay` |
| Delay reruns ignore the delay | `test_reruns_use_the_bench_cost_and_delay` |
| The placebo rank drops ties | `test_a_strategy_that_knows_the_next_return_beats_every_placebo`; one unit test |
| The relative left-tail change has the wrong sign | `test_paired_statistics_agree_with_the_bench_metrics` (unit) |

## S4c 不变量及反向对照（2026-10-14）

以下全部在 `test_research_vector_events_invariants.py`，验收文件由 Claude 提供，原样保留。

| 编号 | 守住的语义 / 测试 | 反向对照 |
|---|---|---|
| 23 | 批模拟逐项等于单条模拟：`test_simulate_many_equals_simulate_row_by_row`，含漂移、成本、调度、交易带和延迟；另查目标宽度 | 不扣成本、漂移不除组合总收益的变异；错误宽度及不可执行、越界目标必须拒绝 |
| 24 | 亏光停止并点名路径与日期：`test_a_path_that_loses_everything_names_the_path_and_the_date` | 合成崩盘中仅第 1 条路径持有归零的 lev3；其余路径不亏光；`test_simulate_many_names_the_path_of_an_unusable_target` 检查上下界和开仓 NaN |
| 25 | 随机择时结果不变：`test_the_placebo_equals_the_per_path_reference`；`test_the_placebo_is_unchanged_across_chunks` | 原 `placebo_targets` + 原 `simulate` 独立逐路径对照；7 路径块、30 次抽样覆盖末尾不满块，防乱序、重复或漏路径 |
| 26 | 手算事件与固定下跌段：`test_events_follow_their_definitions`；`test_event_edges_follow_their_definitions` | gap 等于合并阈值不能合并；收益等于分类阈值必须归类；短事件等长不算短；多事件连乘而非相加；段末当天回补延迟为 0；无减仓/无回补为 None；错位收益日期拒绝 |
| 27 | 设置生效、默认值与指纹隔离：`test_every_event_setting_is_read`；`test_runs_carry_the_event_table_outside_the_fingerprint` 等 | 逐项移动设置，事件表必须变化；配置边界和额外字段拒绝；不同事件设置不能改变指纹；原 bench 配置 sha256 锁定；独立模拟核对 run 自己的事件表，ledger 保存且 report 可读旧记录 |

## S4c 变异证据（2026-10-14）

只在本地短暂变异生产实现，验收测试没有改动；每项以 `-n 16 --dist loadfile` 运行，随后还原。

| 变异 | 失败的验收测试 | 结果 |
|---|---|---|
| `simulate_many` 净收益不扣成本（写为 gross） | `test_simulate_many_equals_simulate_row_by_row` 的 `[rebalance0-0-4.0]`、`[rebalance1-1-25.0]`、`[rebalance3-0-15.0]` | 3 failed，零成本反向对照仍通过 |
| 漂移时不除 `1 + gross` | `test_simulate_many_equals_simulate_row_by_row` 的四个参数用例 | 4 failed |
| 事件合并条件 `<` 改为 `<=` | `test_events_follow_their_definitions`、`test_event_edges_follow_their_definitions` | 2 failed |
| 回补只从段末下一天搜索（保持相对段末的 +1 位置换算） | `test_events_follow_their_definitions` | 1 failed，段末当天已经回补时错误报 1 而非 0；另一个边缘用例通过 |

变异及合成计时日志保存在运行目录 `TRADING-2565-05`，没有读取真实快照。合成计时（3,000 个交易日、1,000 条路径、月度调度）：逐条 `simulate` 19.082099 秒，`simulate_many` 0.153203 秒，约 124.55 倍；净收益最大绝对差为 0。这些是执行性能证据，不是投资结论。

## S4a 不变量及反向对照（2026-10-14）

以下全部在 `test_research_sources_invariants.py`，Claude 提供的验收文件按 SHA256SUMS 原样复制，未修改；只用合成数据。

| 编号 | 守住的语义 / 测试 | 反向对照 |
|---|---|---|
| 28 | `test_known_at_follows_the_publication_lag`、`test_known_at_drops_stale_values`、`test_known_at_never_uses_a_later_value` 及默认过期、缺失和非交易日边缘用例 | 改未来值不能改变当时已知值；不减 lag、不丢 NaN、过期 `>=` 的变异必须失败；正好 5 日保留 |
| 29 | `test_the_ken_french_parser_reads_the_first_block_in_decimals`、`test_the_csv_comes_out_of_the_zip` | 行业文件第二块 9.99 不能进入首块；-99.99/-999 转 NaN；非 zip、零个/多个 CSV 拒绝 |
| 30 | `test_snapshots_are_content_addressed`、`test_the_id_is_twelve_hex_digits_and_the_manifest_has_no_fetch_time` | 不同目录同数据同 id；改一个值改变 id；抓取时间进清单的变异失败 |
| 31 | `test_load_refuses_unchecked_failed_and_altered_snapshots`、`test_check_fails_unordered_empty_and_altered_sources_and_warns_on_gaps`、`test_loaded_frames_are_the_fetched_values_on_their_dates` | 无检查、重复、乱序、空来源、校验和漂移拒绝；WARN 可读；载入值和抓取值一致；正好缺 5 个工作日 PASS，6 个 WARN |
| 32 | `test_no_data_value_is_printed_or_written_to_check_md`、`test_no_value_leaks_from_first_last_or_duplicated_rows` | 合成标记放在首行、末行及重复行，stdout/stderr、check.json/check.md 均不能出现原值或两位小数值 |
| 33 | `test_source_specs_are_strict`、`test_source_specs_refuse_empty_text_and_negative_lags`、`test_duplicate_source_ids_are_refused`、批准来源和原配置哈希测试 | 非法 provider/dataset、额外字段、空文本、负 lag、FRED 零 lag、重复 id 必须拒绝；research_bench.yaml SHA-256 锁定 |

## S4a 变异证据（2026-10-14）

每项只在本地临时变异实现，用 `pytest -n 16 --dist loadfile tests/invariants/test_research_sources_invariants.py -q` 运行，随后还原；验收文件未改。

| 变异 | 失败的验收测试 | 结果 |
|---|---|---|
| `known_at` 参照位置不减 lag | `test_known_at_follows_the_publication_lag`、`test_known_at_drops_stale_values`、`test_known_at_never_uses_a_later_value[1]` 和 `[3]` | 4 failed，28 passed |
| `known_at` 不去掉 NaN | `test_known_at_follows_the_publication_lag`、`test_known_at_does_not_carry_missing_values_past_the_stale_limit` | 2 failed，30 passed |
| 过期判断 `>` 改成 `>=` | `test_known_at_drops_stale_values`、`test_known_at_drops_values_older_than_five_trading_days_by_default`、`test_known_at_does_not_carry_missing_values_past_the_stale_limit`、`test_known_at_places_an_off_calendar_date_on_the_calendar_day_before` | 4 failed，28 passed |
| 解析器非数据行 `break` 改成 `continue`，读到第二块 | `test_the_ken_french_parser_reads_the_first_block_in_decimals`、`test_load_refuses_unchecked_failed_and_altered_snapshots`、`test_check_fails_unordered_empty_and_altered_sources_and_warns_on_gaps`、`test_loaded_frames_are_the_fetched_values_on_their_dates`、`test_a_gap_is_more_than_five_missing_business_days` | 5 failed，27 passed |
| 清单放进抓取时间 | `test_snapshots_are_content_addressed`、`test_the_id_is_twelve_hex_digits_and_the_manifest_has_no_fetch_time` | 2 failed，30 passed |

日志保存在运行目录 `TRADING-2565-06` 的 `mutation-*.log`，不包含真实快照。这些是数据入口正确性证据，不是投资结论。

## S4b 不变量及反向对照（2026-10-14）

以下全部在 `test_research_screen_invariants.py`，Claude 提供的验收文件按 SHA256SUMS 原样复制（`c5612c3d90c6f3717a2f56582bfb887c017695c54696f4f265dbe1b06e27bb20`），没有修改；只用合成数据。

| 编号 | 守住的语义 / 测试 | 反向对照 |
|---|---|---|
| 34 | `test_the_screen_never_reads_past_the_screen_end`、`test_market_statistics_cut_at_the_screen_end`、`test_a_source_enters_at_its_known_time` | 每个市场和来源在 2010-12-31 后污染或截短，JSON 必须完全一致；lag=1 与手算移一天再 lag=0 一致，缺来源拒绝 |
| 35 | `test_a_signal_equal_to_the_coming_return_is_found`、risk oracle、`test_the_expanding_percentile_by_hand`、`test_the_group_table_by_hand`、`test_leave_out_and_partial_correlation_by_hand`、独立噪声和样本不足测试 | oracle IC=1、最小 p；独立噪声在 MDE 内；手算 ties、NaN、分组、前向回撤、逐年/十年剔除和 OLS 残差；行业不得做 bootstrap |
| 36 | `test_a_signal_that_looks_ahead_is_refused`、`test_baselines_do_not_look_ahead`、`test_the_baselines_follow_their_formulas` | 未来收益信号拒绝；未来污染不能改早期基准值，回看窗口用独立数组公式核对 |
| 37 | `test_a_copy_of_a_baseline_is_seen_as_one` | 动量基准复制相关为 1，partial_ic=None，裁决的复制阈值另测 |
| 38 | `test_the_ledger_shows_edits_deletions_and_reordering`、Windows 换行、重复组合拒绝、`test_benjamini_hochberg_runs_over_the_whole_family` | 中间记录改、删、换序要报坏链；CRLF 保持哈希；换规格是新成员，换数据仅增加记录；BH 用全家族固定数值核对 |
| 39 | `test_the_verdict_follows_the_approved_rules`（17 个用例）、QQQ-only、批准默认值 | 淘汰优先；广度 2/3 的舍入容差、p=q、区间上端=0、corr=0.9 边界；剔除不稳不能候选；QQQ-only 永不候选 |
| 40 | `test_the_minimum_detectable_effect_is_the_closed_form`、`test_results_hold_summaries_only`、`test_the_bench_settings_file_is_unchanged` | MDE 固定数值；JSON 无逐日列表，行业区间 None；原 research_bench.yaml SHA-256 锁定 |

## S4b 变异证据（2026-10-14）

每项只在本地临时变异实现，以 `pytest -n 16 --dist loadfile tests/invariants/test_research_screen_invariants.py -q -k ...` 运行对应验收用例，随后还原；验收文件未改。

| 变异 | 失败的验收测试 | 结果 |
|---|---|---|
| 前向收益从 t 起算（shift 从 −h 改成 −(h−1)） | `test_a_signal_equal_to_the_coming_return_is_found`、`test_the_group_table_by_hand` | 2 failed，4.41s |
| 收益不先截到 screen_end | `test_the_screen_never_reads_past_the_screen_end`、`test_market_statistics_cut_at_the_screen_end` | 2 failed，7.40s |
| 跳过 check_no_lookahead | `test_a_signal_that_looks_ahead_is_refused` | 1 failed，6.60s |
| BH 不取从大到小累积最小 | `test_benjamini_hochberg_runs_over_the_whole_family` | 1 failed，4.43s |
| candidate 不要求 leave_out_stable=True | `test_the_verdict_follows_the_approved_rules[change5-inconclusive]` | 1 failed、16 passed，4.35s |
| 不校验 prev_sha256 | `test_the_ledger_shows_edits_deletions_and_reordering` | 1 failed，4.35s |
| 在所有市场做 bootstrap | `test_results_hold_summaries_only` | 1 failed，7.23s |

日志在运行目录 `TRADING-2565-07/mutation-*.log`。51 市场（US 和 49 行业 1926-07..2010、QQQ 1986..2010）、63 日动量、21/63/126 日持有期、默认 2,000 次自助法的 `screen_signal` 合成计时为 **15.655203 秒**（小于 180 秒）；不读真实快照、不打印逐日值，临时合成模块目录在计时后自动删除。这些是工程证据，不是候选或投资结论。

## S4d 不变量及反向对照（2026-10-14）

以下全部在 `test_research_signal_strategy_invariants.py`，Claude 提供的验收文件按 SHA256SUMS 原样复制（`ceaaec51f671350e6e1903416f4e4064218ed0668da1c48ad1300c0951734d77`），没有修改；只用合成数据。

| 编号 | 守住的语义 / 测试 | 反向对照 |
|---|---|---|
| 41 | `test_the_expanding_percentile_is_the_screen_one` | 手算 ties、NaN、扩张热身；改变未来值不影响早期分位 |
| 42 | `test_percentile_scores_and_mappings`、`test_orientation_follows_expected_sign_and_target`、`test_sign_scores_need_no_warm_up_and_average_across_signals`、边界及参数规格测试 | 三种映射、默认参数、step 等边取上一级、零点 0.5、任一信号 NaN 传播、首个有效值前 NaN、之后保持；规格里的 scale=-2 独立验证不允许预注册覆盖；非法参数拒绝 |
| 43 | `test_the_preregistration_pins_each_signal` | 改模块、改规格、缺文件必须拒绝；CRLF 当 LF 时目标不变 |
| 44 | `test_the_bench_check_catches_a_signal_that_looks_ahead`、`test_every_numeric_mapping_parameter_is_read` | 诚实动量通过，未来收益信号被原 bench 前视检查抓到；每个数值映射参数扰动能改变目标，signals/mapping 记 unchecked |
| 45 | `test_sources_enter_the_inputs_as_known_at_each_close` | 与独立 known_at(lag=1) 逐值对照，原输入和收益不变；缺来源拒绝，来源前视信号被抓到 |
| 46 | `test_the_signal_snapshot_is_fixed`、`test_screens_are_cited_by_number`、`test_qqq_q1_reads_as_before`、原配置哈希测试 | LATEST、错误 sig 格式、短筛选号、家族大小 0 拒绝；QQQ-Q1 读旧预注册取新增字段默认值，未指定信号快照的来源元数据不变 |
| 47 | `test_the_generic_strategy_equals_the_rule_written_by_hand` | 与独立手写 210 日均线规则逐日目标、完整运行 strategy/comparison 和参数检查一致 |

## S4d 变异证据（2026-10-14）

每项只在本地临时变异实现，以 `pytest -n 16 --dist loadfile tests/invariants/test_research_signal_strategy_invariants.py -q -k ...` 运行对应验收用例，随后还原；验收文件未改。

| 变异 | 失败的验收测试 | 结果 |
|---|---|---|
| 去掉目标的 ffill（不保持上一仓位） | `test_percentile_scores_and_mappings` 全部五种映射用例 | 5 failed，4.43s |
| favourable 只看 expected_sign，不看 target | `test_orientation_follows_expected_sign_and_target[spec1-expected1]` 和 `[spec2-expected2]` | 2 failed，1 passed，4.93s |
| 比较模块哈希时使用原始字节，不把 CRLF 当 LF | `test_the_preregistration_pins_each_signal` | 1 failed，4.39s |
| `with_signal_sources` 把来源 lag 当 0 | `test_sources_enter_the_inputs_as_known_at_each_close` | 1 failed，4.45s |
| sign 在零点给 1 而不是 0.5 | `test_sign_scores_need_no_warm_up_and_average_across_signals` | 1 failed，4.38s |

日志在运行目录 `TRADING-2565-08/mutation-*.log`。这是工程正确性证据，不是候选、paper-shadow 或生产批准；production_effect=none；broker_action=none。

## TRADING-2565-37 变异证据（2026-10-21）

不变量 53–58 在 `test_research_monthly_sources_invariants.py`；另有两条命令的单测（`tests/test_research_signal_strategy.py`、`tests/test_research_screen.py` 里标着 TRADING-2565-37 的）。每项只在参考实现的副本上临时变异，用 `pytest -n 4 --dist loadfile` 跑上面这个文件、`test_research_sources_invariants.py` 和这两个测试文件（144 项），随后还原；验收文件未改。29 项全部被抓到。

| 变异 | 失败的验收测试（举例） | 结果 |
|---|---|---|
| 不加发布滞后月数；不加已知滞后天数；发布日取 1 日之后的交易日；月份 M 从它自己的 1 日起用 | `test_a_month_is_used_from_the_day_it_is_known`、逐日对照 `[seed]`、问题数据命令那条 | 5–9 failed |
| 不过期；连缺两个月仍带着 | `test_a_second_missing_month_empties_the_source`、逐日对照 `[2]`、`[5]` | 3 failed |
| 不去掉 NaN；同一个月两条也收 | 逐日对照；`test_the_monthly_rule_refuses_bad_inputs` | 7 failed；1 failed |
| `align_source` 把月度当日度；评估台来源列、筛选、试跑、筛选命令、问题数据命令各自只传天数 | `test_align_source_chooses_the_rule_by_frequency`、`test_bench_inputs_take_monthly_sources_by_their_rule`、`test_the_screen_reads_monthly_sources_by_their_rule`、`test_the_trial_reads_monthly_sources_by_their_rule`、`test_cli_screen_aligns_each_source_by_its_spec`、`test_cli_data_aligns_a_monthly_source_from_the_day_its_month_is_known` | 每项 1–5 failed |
| Shiller 允许日度；Ken French 允许月度；日度来源带发布滞后 | `test_monthly_specs_are_strict` 对应的一组 | 各 1 failed |
| 数字 y.1 读成 1 月；字符串 "y.1" 读成 1 月；空行之后继续读；重复表头取第一个；表头行不认 "Date"；重复月份也收 | `test_the_shiller_sheet_is_read_by_its_headers`、`test_the_shiller_rows_end_at_the_first_row_without_a_month`、`test_a_shiller_sheet_without_its_headers_or_rows_is_refused` | 各 1–2 failed |
| 每个 Shiller 来源各下载一次；`fetch.json` 写成 Ken French 的地址 | `test_a_snapshot_carries_the_monthly_sources` | 各 1 failed |
| 检查对月度来源用工作日缺口；不在月初也不判 FAIL；缺一个月不算缺口 | `test_the_check_reads_monthly_dates_by_month` 等 | 1–4 failed |
| 配置里股息的发布滞后写成 3 个月 | `test_the_approved_monthly_sources_are_in_the_settings_file` | 1 failed |

第一轮有 3 项没被抓到（问题数据命令只传天数、字符串 "y.1"、空行之后继续读），补了问题数据命令里一月份观测那条和 `test_the_shiller_rows_end_at_the_first_row_without_a_month` 以后都抓到。变异脚本和逐项结果在项目文件 `knowledge/claude/qqq-options/auto-loop/build/ref-TRADING-2565-37/`。这些是数据入口正确性证据，不是投资结论。

## TRADING-2565-39 变异证据（2026-10-21）

不变量 59–63 在 `test_research_portfolio_invariants.py`；验收单测在 `tests/test_research_portfolio.py` 和 `tests/test_research_reserve.py`、`test_research_trial.py` 里标着组合尺子的几条。每项只在参考实现的副本上临时变异，先跑 `test_research_portfolio.py` 和这个不变量文件，没抓到再跑 `test_research_reserve.py`、`test_research_trial.py`、`test_research_gate_false_pass.py`、`test_research_falsify.py`（`pytest -x -n 4`），随后还原；验收文件未改。53 项里 52 项被抓到，剩下 1 项是等价变异。

| 变异 | 失败的验收测试（举例） | 结果 |
|---|---|---|
| 计入线改成 −3%；平时超额退回线改成 60%；从不退回或总是退回；平时日子漏掉段的首月或末月；平时超额按自然日年化或用简单收益 | `test_a_decline_counts_when_the_cash_mix_loses_more_than_two_percent`、`test_the_fallback_line_is_half_the_return_days`、和探针逐项相等那条、`test_a_constant_carry_is_removed_and_cushions_nothing` | 各 1–2 failed |
| 腿按 365 天年化；市场腿用现金；整窗超额用差不用比；几何差反号；储备自身超额乘 w；再平衡的 B 用储备 | 和探针逐项相等那条、`test_the_geometric_difference_is_own_excess_plus_rebalancing` | 各 1–4 failed |
| 缓冲多扣一个月或扣整份储备；r 除以策略的损失；段内现金组合的损失取策略的；r = 0 算有缓冲；中位换均值、最小换最大；不计入名单列成计入的 | 和探针逐项相等那条、`test_a_decline_with_no_cushion_is_not_cushioned`、`test_a_decline_where_the_cash_mix_loses_little_is_listed_not_counted` | 各 1–2 failed |
| 尺子不查空的下跌段清单（`portfolio_section` 自己也要拒绝）；对照用基准的现金 | `test_the_ruler_needs_a_reserve_and_the_declines`、`test_the_fallback_line_is_half_the_return_days` | 各 1–2 failed |
| 开段线 12%；正好跌到线上不开段；下跌段用 20% 的线；核对不分种类；核对漏报清单外的段；慢熊要 7 个月 | `test_the_declines_are_the_probe_declines`、`test_a_fall_of_exactly_the_line_opens_a_decline`、`test_the_decline_check_compares_declines_only`、`test_recomputing_the_declines_agrees_and_names_any_difference`、`test_the_split_keeps_the_six_month_line_of_the_drops` | 各 1 failed |
| 现金的固定比例也用尺子；尺子判每个窗口；没有尺子算没过、算过、排在没过之前；权重固定 0.6；择时规则不只读；门的清单检查漏三种；相接的两段不算重叠；重复的窗口名放过；核对读慢熊清单；没有清单照跑 | `test_only_a_fixed_mix_with_a_reserve_uses_the_ruler`、`test_no_ruler_is_neither_a_pass_nor_a_failure`、`test_each_fixed_mix_is_ruled_at_its_own_weight`、`test_malformed_portfolio_fields_are_refused`、`test_a_reserve_mix_on_a_window_without_declines_is_refused` 等 | 各 1 failed |
| 报告对调 A、B；老记录不注；账本漏 `gate_outcome`；现金储备也算尺子；正式题能引用 `portfolio.*`；缺节时报错；`trial-run` 不印没有尺子；`trial-segments` 不认 `--declines` | 报告、账本和命令的那几条，`test_a_question_cannot_rule_on_the_portfolio_yet`、`test_a_missing_section_fails_a_rule_without_an_error` | 各 1–2 failed |

第一轮跑了 51 项（第 53 项超时没跑，第 30 项的锚点对上两处没跑成），13 项没被抓到：一项是下面的等价变异，一项（第 23 项）乘的是 0、等于没变，改成「段内现金组合的损失取策略的」。补了 10 条测试后重跑，其余 11 项和改过的第 23 项、第 30 项、第 53 项都抓到。补的测试：2% 计入线两侧、平时超额退回线两侧（并和探针的平时超额逐数相等）、r = 0 不算有缓冲、`portfolio_section` 自己拒绝空清单、正好跌到 10% 开段、清单核对只比下跌段、拆出循环后慢熊仍是 6 个月、相接的两段算重叠、各配置按自己的权重、门里没有清单的窗口拒绝运行。剩下的等价变异：「−2% 正好计入」（段内收益算不出正好 −0.02：1 − 0.02 − 1 是比 −0.02 略小的浮点数）。变异脚本和逐项结果在项目文件 `knowledge/claude/qqq-options/auto-loop/build/ref-TRADING-2565-39/`。这些是评估台正确性证据，不是投资结论。

## TRADING-2565-40 变异证据（2026-10-21）

不变量 64–67 在 `test_research_shiller_treasury_invariants.py`；验收单测在 `tests/test_research_shiller_treasury.py`、`tests/test_research_treasury_stand_in.py`，以及 `test_research_reserve.py`、`test_research_site_zh.py` 里标着 Shiller 国债的几条。每项只在参考实现的副本上临时变异，先跑这三个文件，没抓到再跑 `test_research_site_zh.py`、`test_research_reserve.py`、`test_research_portfolio_invariants.py`、`test_research_site.py`、`test_research_trial.py`（`pytest -x -n 4`），随后还原；验收文件未改。52 项全部被抓到。

| 变异 | 失败的验收测试（举例） | 结果 |
|---|---|---|
| 票息用本月利率；不按上月利率重定价；往后看一个月；月收益按天数简单除开；每月多摊一天；平价价格按年复利；日频国债的票息按 360 天 | `test_a_month_reprices_the_par_bond_from_the_last_month_s_yield`、`test_each_month_is_the_par_bond_move_plus_a_twelfth_coupon`、`test_a_constant_yield_compounds_to_its_monthly_coupon`、`test_the_price_is_the_daily_treasury_s_price` | 各 1–4 failed |
| 缺的月份沿用上月；月利率不查单位；同一个月两条也收；不要求 `value` 列 | `test_a_month_without_both_yields_is_empty`、`test_bad_yields_are_refused`、`test_both_reserves_attach_and_the_daily_one_is_unchanged` | 各 1 failed |
| 不挂 Shiller 来源；Shiller 储备按日利率定价；总是新建评估台数据；储备名不认 Shiller；序列名写成 DGS10 的 | `test_both_reserves_attach_and_the_daily_one_is_unchanged`、`test_the_reserve_is_known_by_name_and_source`、`test_a_constant_yield_earns_a_twelfth_of_it_each_month_spread_over_the_dates` | 各 1–2 failed |
| 相关线 0.85；一致线 11 次；正好 0.90 算对不上；两条线满足一条就算能用；按月收益相关判；下跌一致按比值判 | `test_the_check_is_fixed_before_the_run`、`test_the_stand_in_rule_and_the_plan_are_fixed`、`test_an_unrelated_rate_diverges`、`test_close_reserves_agree_and_are_usable` | 各 1–2 failed |
| 插值段用一阶差判平；变化的标准差用水平算；平段步长 0.1 | `test_the_rate_shape_names_an_interpolated_period` | 各 1–2 failed |
| 区间收益早一年起、相加不复利；储备、利率、DGS10、数据不截在 2010 年；缺储备不查；用别的窗口的下跌段；DGS10 取成 Shiller 来源 | `test_the_period_returns_compound_the_window_s_days`、`test_the_cut_keeps_the_reserves_and_nothing_after_2010`、`test_the_inputs_are_the_plan_s_data_up_to_2010` | 各 1–2 failed |
| 尺子权重 0.5；结果文件允许覆盖；窗口取市场自己的类型 | `test_each_reserve_gets_the_ruler_of_a_60_40_mix`、`test_the_cli_writes_once_and_prints_the_verdict`、`test_the_check_is_fixed_before_the_run` | 各 1 failed |
| 储备组合的记录按择时规则判；门的结果不往下传；没有尺子就跳过；Shiller 储备显示成 DGS10；T0008 主配置持 DGS10 国债或写成 70/30；报告里没有 Shiller 国债的名字 | `test_a_reserve_mix_is_shown_by_the_portfolio_ruler`、`test_the_stand_in_rule_and_the_plan_are_fixed`、`test_a_mix_with_the_shiller_treasury_is_ruled_on_the_first_stage_window` | 各 1 failed |
| 同口径那行（只印不判）：月均取月末一天；票息用本月；不重定价；早一年起；按利率变化算相关；利率差带符号；整行漏掉；打印时把最大差写成平均差 | `test_an_unrelated_rate_diverges`、`test_close_reserves_agree_and_are_usable`、`test_the_same_basis_prices_each_month_from_the_month_before`、`test_the_cli_writes_once_and_prints_the_verdict` | 各 1–3 failed |

第一轮 41 项全部抓到。按复盘线程的意见改了标签、加了同口径那行和 T0008 的单位表之后补了 11 项（第 42–52 项），9 项抓到；「同口径按利率变化算相关」和「打印时把最大差写成平均差」两项没抓到，补了两条断言（用两条不相关的利率独立重算同口径相关；打印行用平均差和最大差不同的数据核对全文）以后都抓到。第 31 项的锚点随载入代码改过；最后在定稿代码上 52 项整套重跑，全部抓到。变异脚本和逐项结果在项目文件 `knowledge/claude/qqq-options/auto-loop/build/ref-TRADING-2565-40/`。这些是评估台正确性证据，不是投资结论。

## TRADING-2565-88 变异证据（2026-10-29）

不变量 58（批准的月度来源改成十条）和新的不变量 68 在 `test_research_monthly_sources_invariants.py`，批准的来源十八条在 `test_research_sources_invariants.py`。每项只在这批的配置和 `signal_sources.py` 的副本上临时变异，用 `pytest -n 4` 跑这两个文件（67 项），随后还原；验收文件未改。10 项全部被抓到。

| 变异 | 失败的验收测试 | 结果 |
|---|---|---|
| 检查把月度来源结束以后、到最新的月度来源为止的月份算缺口；把开始以前的月份算缺口；比最新的月度来源早结束就判 FAIL | `test_a_monthly_source_may_end_early_or_start_late` | 各 1 failed |
| 取数把月度 FRED 序列往后补到别的来源的最后一个月；载入时把月度来源补成全部月度来源的月份 | `test_a_monthly_source_may_end_early_or_start_late` | 各 1 failed |
| `UNRATE` 的已知滞后写成 1 天；m08292a 的发布滞后写成 1 个月 | `test_the_approved_monthly_sources_are_in_the_settings_file` | 各 1 failed |
| m08292b 换成不季调的 m08292c | 批准的月度来源那条，和取数用假 FRED 数据的十一条（假数据里没有这条序列） | 12 failed |
| `UNRATE` 换一个来源名；漏掉 `UNRATE` | 两条批准来源和 `test_a_monthly_source_may_end_early_or_start_late` | 各 3 failed |

第一轮前两项插在缺口重新计算之前，被覆盖，等于没变（67 passed）；挪到缺口算完之后再跑都抓到。变异脚本和逐项结果在项目文件 `knowledge/claude/runs/TRADING-2565-88/draft/`。这些是数据入口正确性证据，不是投资结论。

## TRADING-2565-91 变异证据（2026-10-29）

不变量 58（批准的月度来源改成十一条）和新的不变量 69–70 在 `test_research_monthly_sources_invariants.py`，批准的来源十九条在 `test_research_sources_invariants.py`。代码由 pi 写；测试先写，每项只在循环线程的参考实现（不进仓库）和这批配置的副本上临时变异，用 `pytest -n 4` 跑这两个文件（100 项），随后还原；验收文件未改。30 项全部被抓到。

| 变异 | 失败的验收测试（举例） | 结果 |
|---|---|---|
| 取第一张表，不按名字 `news_implied_volatility` 找；表头区分大小写 | `test_the_nvix_workbook_is_read_by_its_sheet_and_headers`、`test_the_nvix_headers_may_be_inline_text_in_any_case_and_order`、`test_the_manela_workbook_is_downloaded_with_requests` | 各 3 failed |
| 文字 `NaN` 不算缺值；错误格子当文字读 | `test_the_nvix_workbook_is_read_by_its_sheet_and_headers`、`test_the_manela_workbook_is_downloaded_with_requests` | 各 2 failed |
| 不是月末的日期也收；跳了一个月也收；报错带上格子的文字；成员不限大小；有 `<!DOCTYPE` 照读；路径带 `..` 或不在 `xl/` 下照读；不是 zip 时抛 `BadZipFile`；坏 XML 抛 `ParseError` | `test_a_bad_nvix_workbook_is_refused_without_naming_a_value` 对应的一组 | 各 1–2 failed |
| `/` 开头的表路径前面又补 `xl/`；内联字符串不当文字；空行报错 | `test_the_nvix_headers_may_be_inline_text_in_any_case_and_order` | 各 1 failed |
| `fetch.json` 给 NVIX 写 Shiller 的地址 | `test_a_snapshot_carries_nvix` | 1 failed |
| 下载带浏览器的 User-Agent；不管 HTTP 错误 | `test_the_manela_workbook_is_downloaded_with_requests` | 各 1 failed |
| `fetch` 命令不传 `--manela-url` | `test_the_fetch_command_takes_a_manela_url` | 1 failed |
| Manela 来源可以没有已知滞后；可以是任何一列 | `test_manela_specs_are_the_monthly_nvix_column_with_a_lag` | 各 1 failed |
| 配置里 NVIX 的已知滞后写成 1 天；发布滞后写成 1 个月 | `test_the_approved_monthly_sources_are_in_the_settings_file` | 各 1 failed |
| 数值格子和日期格子直接 `float()`（Python 自己的错误信息带着那段文字）；共享字符串下标越界抛 `IndexError`；下标不是数时直接 `int()`；表头不必在第 1 行 | `test_a_bad_nvix_workbook_is_refused_without_naming_a_value` 对应的一组 | 各 1 failed |
| 空的 `<v></v>` 报错；空文字不算缺值 | `test_the_nvix_headers_may_be_inline_text_in_any_case_and_order` | 各 1 failed |

第一轮「不是月末的日期也收」没被抓到：坏例子把八月那行写成 9 月 1 日，落进了下一行的月份，按重复月份报错；改成同一个月的 15 日以后抓到。复盘线程另做了 7 项（最后两行），起初一项都没抓到：坏例子只盖了自己写的报错，没盖 Python 自己抛的错误（信息里带值、或者不是 `ValueError`），也没有空文字和空值；补了五个坏例子（数值、日期、共享字符串下标不是数，共享字符串不在，表头在第 2 行）和一条空值的断言以后都抓到，最后 30 项整套重跑全部抓到。变异脚本和逐项结果在项目文件 `knowledge/claude/runs/TRADING-2565-91/draft/`。这些是数据入口正确性证据，不是投资结论。

## TRADING-2565-94 变异证据（2026-10-29）

TRADING-2565-91 的读法要求每个日期都是月末；Manela 的工作簿把 1892-02（NVIX 缺值的月份）写成 18920228，研究会话取数时整份被拒。这一批改成日期只要是真实存在的 yyyymmdd 就换成那个月的月初，月份仍须一个接一个、不重复（不变量 69）。代码由 pi 写；测试先写，每项只在循环线程的参考实现（不进仓库）上临时变异，用 `pytest -n 4` 跑 `test_research_monthly_sources_invariants.py` 和 `test_research_sources_invariants.py`（102 项），随后还原；验收文件未改。8 项全部被抓到。

| 变异 | 失败的验收测试（举例） | 结果 |
|---|---|---|
| 照 TRADING-2565-91 只收月末；只收 28 日以后；不是月末的那一行算缺值 | `test_an_nvix_day_that_is_not_the_last_of_its_month_names_its_month` | 各 1 failed |
| 不是月末的那一行跳过 | `test_an_nvix_day_that_is_not_the_last_of_its_month_names_its_month`、`test_a_bad_nvix_workbook_is_refused_without_naming_a_value[a second day of the same month]` | 2 failed |
| 日历上没有的日子按年月读 | `test_a_bad_nvix_workbook_is_refused_without_naming_a_value[a day that is not in the calendar]` | 1 failed |
| 不是月末的日子算下个月 | `test_an_nvix_day_that_is_not_the_last_of_its_month_names_its_month`、`test_the_nvix_workbook_is_read_by_its_sheet_and_headers`、`test_the_nvix_headers_may_be_inline_text_in_any_case_and_order` | 3 failed |
| 重复或更早的月份也收 | `test_a_bad_nvix_workbook_is_refused_without_naming_a_value` 的 `a second day of the same month`、`an earlier month` | 2 failed |
| 报错带上日期 | `test_a_bad_nvix_workbook_is_refused_without_naming_a_value` 的四个日期坏例子 | 4 failed |

TRADING-2565-91 证据表里「不是月末的日期也收」那一项现在是规定的读法，不再是变异。第一轮「同一个月的第二个日子」把八月那行改成 7 月 15 日，后面就跳了一个月，按跳月报错，「重复或更早的月份也收」只抓到更早的月份；改成多插一行 7 月 15 日以后两个都抓到。变异脚本和逐项结果在项目文件 `knowledge/claude/runs/TRADING-2565-94/draft/`。这些是数据入口正确性证据，不是投资结论。

## TRADING-2565-98 变异证据（2026-10-30）

新的不变量 71–73 在 `test_research_earnings_events_invariants.py`（48 项）。代码由 pi 写；测试先写，每项只在循环线程的参考实现（不进仓库）和这批配置的副本上临时变异，跑这一个文件，随后还原；验收文件未改。54 项全部被抓到。

| 变异 | 失败的验收测试（举例） | 结果 |
|---|---|---|
| `data_end` 可以过 2010-12-31；开发窗口的终点写成 2011-12-31 | `test_a_spec_stays_inside_the_development_window` | 各 1–2 failed |
| 留 `filing_start` 以前或 `data_end` 以后的申报；留别的表格类型；留 `price_start` 以前或 `data_end` 以后的价格 | `test_the_snapshot_keeps_the_window_only`、`test_an_empty_window_is_an_empty_list_not_an_error`、`test_only_a_checked_unchanged_snapshot_loads` | 各 5 failed |
| 没有交集的老页也请求；向 FMP 要 `data_end` 以后的日子 | `test_the_snapshot_keeps_the_window_only`、`test_the_fetch_command_sends_the_user_agent_and_never_keeps_it` | 各 1–2 failed |
| 不看曾用名；不核名字；先写 `LATEST` 再取数 | `test_a_fetch_writes_nothing_unless_everything_worked` 等 | 1–28 failed |
| 持仓文件改换行；取数时间进内容地址；id 只算申报 | `test_the_snapshot_id_is_the_content_address` 等 | 各 1–6 failed |
| `check` 不核哈希、放过窗口外、重复、别的表格类型、未知 CIK 的申报，放过没有时间的结果 8-K，接收时间宽松地读 | `test_the_check_fails_bad_content` 对应的一组 | 各 1–3 failed |
| 8-K/A 算结果申报；items 当文字找；小时按 UTC 或固定的东部标准时间数 | `test_results_filings_are_8k_with_item_2_02_or_12`、`test_the_check_counts_results_filings_by_their_eastern_hour` | 各 1–2 failed |
| 不找年份或合计的标记；找标记以前不反转义、不合并断行、不去标签；缺持仓文件也过 | `test_the_check_fails_bad_content`、`test_the_snapshot_keeps_the_window_only` 等 | 1–5 failed |
| 报告里记价格表或申报表解析出错的原文；价格转不了数时异常直接漏出 | `test_the_check_fails_bad_content` 的 `a price that is not a number`、`a day that is not a date`、`a CIK that is not a number` | 各 1–2 failed |
| 放过零价、重复的日子、窗口外的价格、没配置的代码、没有价格的代码；价格缺口判失败或不警告 | `test_the_check_fails_bad_content`、`test_a_price_gap_warns` | 各 1–2 failed |
| 没检查的快照也能读；读时不核哈希；`check` 印价格 | `test_only_a_checked_unchanged_snapshot_loads`、`test_the_check_fails_bad_content` | 1–19 failed |
| 请求前不停；不带 User-Agent；印出 User-Agent；没有 User-Agent 也取 | 不变量 73 的三条命令测试 | 各 1–2 failed |
| 配置：Oracle 用旧 CIK 777676；`data_end` 写成 2011-01-03；给 Dell 一个 FMP 代码；少一份持仓文件 | `test_the_settings_file_names_the_issuers_and_documents` | 各 1 failed |

第一版 45 项测试上，复盘线程提出两处没盖到的：真文件里「September 30,」和年份可能断在两行、HTML 用 `&#160;`，标记规整不对时 C 区会误报；解析出错时 pandas 和 `int()` 的错误信息带原值。补了两份持仓文件的写法和三个坏例子（价格不是数、日子不是日期、CIK 不是数）以后，对应的 6 项都抓到，最后 54 项整套重跑全部抓到。变异脚本和逐项结果在项目文件 `knowledge/claude/runs/TRADING-2565-98/draft/`。这些是数据入口正确性证据，不是投资结论。

## TRADING-2565-129 变异证据（2026-11-12）

新的不变量 74–75 在 `test_research_earnings_after_2010_invariants.py`（31 项）。代码由 pi 写；测试先写，每项只在循环线程的参考实现（不进仓库）上临时变异，跑新文件和 `test_research_earnings_events_invariants.py`（共 79 项），随后还原；验收文件未改。29 项全部被抓到。

| 变异 | 失败的验收测试（举例） | 结果 |
|---|---|---|
| 写了窗口的配置可以不写决定号、可以有 `price_start`、可以给 FMP 代码、终点可以不过 2010 年、起点可以晚于终点；决定号不按格式 | `test_a_window_spec_names_its_window_and_decision_and_asks_for_no_price` | 各 1–2 failed |
| 没写窗口的配置可以写决定号；它的快照清单多出空的窗口字段 | `test_a_spec_without_a_window_keeps_its_old_rules`、`test_a_spec_without_a_window_fetches_the_same_snapshot_as_before` | 各 1 failed |
| 不核登记表这一段，或只漏核起点、终点、角色、读法中的一样 | `test_a_window_read_needs_the_registered_window_the_decision_and_the_qqq_close` | 1–4 failed |
| 不在需求文档里找决定号；按子串找（更长的决定号也算） | 同上、`test_the_check_fails_a_window_snapshot_once_its_window_no_longer_holds` | 1–3 failed |
| QQQ 快照不看检查状态、不核是哪一份；放过晚于最后收盘的终点；终点等于最后收盘也拒绝；最后收盘读成第一天 | 同上、`test_the_window_snapshot_keeps_the_span_and_no_price`、`test_the_real_window_and_decision_are_registered` | 1–5 failed |
| 取数前不核窗口；核对时不核窗口，或窗口不对也不判失败 | 同上、`test_the_check_fails_a_window_snapshot_once_its_window_no_longer_holds` | 1–13 failed |
| 命令总建价格源；不认 `--spec`；`fetch.json` 对每份配置都写 FMP | `test_the_fetch_command_reads_the_named_settings_and_builds_no_price_source`、`test_the_window_snapshot_keeps_the_span_and_no_price` | 各 1 failed |
| 留 `data_end` 以后的申报；一家只取第一个 CIK；第二个 CIK 不核名字 | `test_the_window_snapshot_keeps_the_span_and_no_price`、`test_both_ciks_of_one_issuer_count_and_each_must_name_it` 等 | 1–8 failed |

没写窗口的配置用这批以前的代码（main aa65cd8a）取同一份合成数据得到的内容地址写死在测试里，新代码要得到同一个。变异脚本和逐项结果在项目文件 `knowledge/claude/runs/TRADING-2565-129/draft/`。这些是数据入口正确性证据，不是投资结论。

## TRADING-2567-41 变异证据（2026-11-22）

新的不变量 76–78 在 `test_research_option_indices_invariants.py`（70 项）。代码由 pi 写；测试先写，每项只在期权线程打包时的参考实现（不进仓库）上临时变异，跑新文件，随后还原；验收文件未改。17 项全部被抓到。

| 变异 | 失败的验收测试（举例） | 结果 |
|---|---|---|
| 接缝那天的收益差不查；不查第二段是不是从下一个交易日开始 | `test_the_seam_checks_the_next_trading_day_and_the_seam_day_return` | 各 1 failed |
| 2001-09 的已知休市也算缺口；首日宽限放到 30 天；单日上限放到 50%；早于 QQQ 快照结束不判失败 | `test_the_known_2001_closure_is_not_a_gap`、`test_each_data_fault_fails_the_check` | 各 1 failed |
| 决定号按子串找（更长的决定号也算） | `test_the_fetch_needs_the_decision_in_the_requirements` | 1 failed |
| 交易日上的休市标记不警告；核对副本容差放到 1e-2；基期不查 | `test_each_warning_warns_without_failing` | 各 1 failed |
| `load_snapshot` 不看检查状态 | `test_each_data_fault_fails_the_check` | 1 failed |
| 第一段不在 2021-08-20 截断；FRED 的 "." 读成 0 | `test_the_parts_are_cut_at_the_spec_dates_even_when_the_files_overlap`、`test_files_are_read_by_header_name_in_file_order` | 各 1 failed |
| 方法文件失败整次失败；解析以前先写文件 | `test_a_failed_document_is_recorded_and_warned_not_fatal`、`test_a_fetch_writes_nothing_unless_every_data_file_works` | 各 1 failed |
| 错误信息带出格子；快照号不含规格 | `test_a_bad_file_names_the_file_and_row_never_the_cell`、`test_a_failed_document_is_recorded_and_warned_not_fatal` | 各 1 failed |

打印模块 `research_probes/option_index_table.py`（B 区）的 44 项验收测试在 `tests/test_research_option_index_table.py`，另做的 17 项变异（期权腿成本按收益乘、不乘腿数、换仓日不往前取、回撤比较反了、稳健格换 L* 或用主算的腿成本、检查时在 Q 段自检、不写读取记录、判定不看稳健、hold 不跨缺日复利、上线后一行晚一天、成本敏感性沿用主算的 L*、不查上界、Q 段不自检、beta 对照扣成本、去掉第二次运行的拒绝、BXN 的 P 段从 2009-06-22 起）也都被抓到。变异脚本和逐项结果在项目文件 `knowledge/claude/runs/TRADING-2567-41/draft/`。这些是数据入口和打印模块正确性的证据，不是投资结论。

## TRADING-2567-42 变异证据（2026-11-23）

修补：电脑上第一次 `fetch` 停在「bxn_fred: row 38 has an unreadable value」，什么也没写。FRED 现在的 fredgraph.csv（表头 `observation_date`）休市日留空，不是需求里写的 "."。有休市标记的来源里 "." 和空值（含只有空格、只有一对引号）都读成休市日，走原来的休市路径；没有休市标记的来源里空值照旧报错；"NA"、".."、"#N/A" 这类值照旧报错。顺带把日期写法放到 11-22 只读探查读过每一行的四种（`YYYY-MM-DD`、`M/D/YYYY`、`M/D/YY`、`D-Mon-YYYY`，英文月份缩写、大小写不限）：探查没印每个文件用哪一种，Cboe 那份已经读过了，Nasdaq 那两份还没读到。不变量 76 的说明跟着改，新增 14 项（共 84 项）。代码由 pi 写；每项只在打包线程的参考修补（不进仓库）上临时变异，跑这个文件，随后还原；验收文件未改。11 个变异全部被抓到：

| 变异 | 失败的验收测试（举例） | 结果 |
|---|---|---|
| 空值不当休市；"." 不当休市；没有标记的来源也把空值当休市；把 "NA"、".."、"#N/A" 也当休市 | `test_a_closed_day_is_a_dot_or_an_empty_value_in_a_file_with_a_marker`、`test_files_are_read_by_header_name_in_file_order`、`test_an_empty_value_is_an_error_in_a_file_without_a_marker`、`test_a_bad_file_names_the_file_and_row_never_the_cell` | 各 1 failed |
| 不认两位年份；两位年份按日/月读；不认月份缩写；月份缩写分大小写；月份差一；日和月对调；月份缩写配两位年份也认 | `test_dates_are_read_in_the_four_forms_the_probe_parsed`、`test_a_bad_file_names_the_file_and_row_never_the_cell` | 各 1 failed |

`test_empty_fred_closed_days_and_other_date_forms_give_the_same_check` 把同一个合成世界写成 FRED 空值、Cboe 和 Nasdaq 用另外两种日期，检查报告（快照号以外）和载入的三条序列要和写成 "." 的那份完全一样。变异脚本、清单和逐项结果在项目文件 `knowledge/claude/runs/TRADING-2567-42/draft/`。

## TRADING-2567-43 变异证据（2026-11-24）

修补：-42 之后电脑上的 `fetch` 读过了 Cboe 和 FRED 的 BXN，停在「nqtri_nasdaq: not UTF-8 text」，什么也没写。11-22 的只读探查按 Latin-1 读过这份文件，表头是 `Date`、`NQTRI`，每行都有日期和数，所以不是 UTF-8 的字节只在格子两边或探查没读的列里。现在文件先按 UTF-8 读（去掉字节顺序标记），不行按 Windows-1252，再不行按 Latin-1；表头名去掉两边空白（含不换行空格），逗号后的空格跳过（引号里的千分位照旧是一个格子），`YYYY-MM-DD` 的月和日可以是一位（探查的 `%Y-%m-%d` 也这样读）。日期、数值和表头名照旧逐字核对，读不懂照旧报文件和行；快照存的是下载的原样字节，检查用同一个函数读。不变量 76 的说明跟着改，新增 10 项（共 94 项）。代码由 pi 写；每项只在打包线程的参考修补（不进仓库）上临时变异，跑这个文件，随后还原；验收文件未改。11 个变异全部被抓到：

| 变异 | 失败的验收测试（举例） | 结果 |
|---|---|---|
| 不用 Windows-1252（直接 Latin-1）；Windows-1252 排在 UTF-8 前；没有 Latin-1 兜底；字节顺序标记只在 UTF-8 里去掉；UTF-8 解码忽略或替换坏字节 | `test_a_bad_file_names_the_file_and_row_never_the_cell`、`test_a_file_that_is_not_utf8_is_read_as_windows_1252_then_latin_1` | 各 1 failed |
| 表头名不去空白；逗号后的空格不跳过；`YYYY-MM-DD` 要两位月日；月和日对调；两位年份也认 | `test_a_file_that_is_not_utf8_is_read_as_windows_1252_then_latin_1`、`test_spaces_after_commas_and_iso_dates_without_zeros_are_read`、`test_files_are_read_by_header_name_in_file_order` | 各 1 failed |

`test_windows_1252_nasdaq_files_with_another_column_give_the_same_check` 把同一个合成世界的两份 Nasdaq 文件写成 Windows-1252、CRLF 换行、表头名带不换行空格、多一列，快照里的原样字节要和下载的一样，检查报告（快照号以外）和载入的三条序列要和 UTF-8 那份完全一样。变异脚本、清单和逐项结果在项目文件 `knowledge/claude/runs/TRADING-2567-43/draft/`。

## TRADING-2577-01 变异证据（2026-12-11）

新的不变量 79–81 在 `test_research_ai_chain_relations_invariants.py`（105 项）。代码由 pi 写；测试先写，每项只在打包线程的参考实现（不进仓库）上临时变异，跑这个文件，随后还原；验收文件未改。第一轮 84 个变异抓到 82 个。漏的两个：一个是每家公司里 CIK 不重复的检查，全规格的 CIK 不重复已经管住它，参考实现删掉了这条多余的检查；一个是有行以后价格源返回空表（不是抛「空窗口」的错误）也被跳过，补了这个例子。第二轮 3 个（这一条、只按全规格查 CIK 不重复、模块里用 `print`）全部抓到。复盘线程审包后改了重复受理号的判法（同一家公司两个 CIK 下的联合申报不判失败、只数一次），第三轮 7 个（同一份申报数两次、任何重复都判失败、同一 CIK 下重复不判、跨两家公司不判、跨公司按 CIK 数、共享按 CIK 数、共享不数）全部抓到。

| 变异 | 失败的验收测试（举例） | 结果 |
|---|---|---|
| 规格：`data_end` 过窗口终点、`price_start` 早于回看、基准没有 SPY、公司不在链上、名字或 CIK 重复、`fund_source` 随便放、可以外传 | `test_a_spec_is_fixed_to_its_window_decision_and_names` | 各 1 failed |
| 窗口：不核起点、终点、角色、读法、回看、题型中的一样；不看 `question_windows`；决定号按子串找；不核 `data_end` 或 `price_start`；取数前不核窗口 | `test_the_fetch_and_the_check_need_the_registered_window_and_the_decision` | 各 1 failed |
| 取数：不看曾用名；不核名字；每一页都请求；留 `data_end` 以后、`filing_start` 以前的申报或别的表格；缺 `fund.json` 也过；`fund.json` 不按字节；价格不截在区间里；上市以前的空段不跳过；什么错误都当空段；有行以后的空段或空表也跳过；重叠日不核 | `test_the_snapshot_keeps_the_span_only`、`test_prices_outside_the_span_never_reach_a_file`、`test_a_fetch_writes_nothing_unless_everything_worked` 等 | 各 1 failed |
| 快照号含取数时间；清单里 `fund.json` 的哈希不对；快照号认大写 | `test_the_snapshot_id_is_the_content_address`、`test_a_snapshot_id_must_be_one` 等 | 各 1 failed |
| 8-K/A 算结果 8-K；items 当文字找；按 UTC 或固定的东部标准时间数；9:30 算盘前；16:00 算盘中；从 2016 年数；每个 8-K 都数；标错项目那三次数进 8-K/A | `test_the_check_counts_results_8ks_by_their_eastern_time`、`test_results_8ks_are_8ks_with_item_2_02` | 各 1 failed |
| 申报：行数和清单不同、区间外、同一 CIK 下重复、跨两家公司重复、别的表格、未知 CIK、没有时间的结果 8-K 不判失败；同一家公司两个 CIK 下的申报判失败或数两次 | `test_the_check_fails_bad_content`、`test_a_changed_byte_or_a_bad_manifest_fails`、`test_one_filing_under_two_ciks_of_one_company_is_counted_once` | 各 1 failed |
| 价格：行数和清单不同、非正、重复、`data_end` 以后、`price_start` 以前、未知代码、缺代码不判失败；基准缺口不判失败；基准从 2017-01-03 起算；缺口放到 10 个工作日；缺口判失败；不数对 SPY 缺的天数；最大涨跌按带符号排 | `test_the_check_fails_bad_content`、`test_a_benchmark_gap_fails`、`test_a_names_gap_of_more_than_five_weekdays_warns` 等 | 各 1 failed |
| `check` 印最后收盘价或申报列表 | `test_the_check_counts_results_8ks_by_their_eastern_time` | 各 1 failed |
| `fund.json`：`fund_guard` 判失败；数进业绩预告或空反应；2025 年算进 2026；季度不排序；正好 100 天算缺一季；首末写到日 | `test_the_check_counts_results_8ks_by_their_eastern_time`、`test_a_fund_guard_that_does_not_match_warns`、`test_the_fund_counts_follow_v0` | 各 1 failed |
| 清单的内容地址不核；检查不判窗口；不核哈希；`load_snapshot` 不看检查状态、检查过的快照号或哈希 | `test_a_changed_byte_or_a_bad_manifest_fails`、`test_only_a_checked_unchanged_snapshot_loads` 等 | 各 1 failed |
| 请求前不停；不带 User-Agent；印出 User-Agent；没有 User-Agent 也取；不认 `--spec`；`check` 失败也退出 0；模块里用 `print` | 命令的四条测试、`test_the_module_names_no_other_source_or_model` | 各 1 failed |

登记册的格式测试 `tests/test_research_ai_chain_registry.py`（B 区，8 项）另做 8 个变异（少一条多跑的 id、规则 12 不作废、按 41 校正、60% 不标看过才定、换回 Bonferroni、事后分组计次数、上限改成 evidence、替 v0 填机制），全部抓到；审包后又做 6 个（多跑的指引毛利率那条不作废、`pending` 不排第一、上限不写管哪几条、事实族报告次数写 0、多跑的不写脚本行号、中位数阈值漏多跑的两条），全部抓到。变异脚本和逐项结果在项目文件 `knowledge/claude/runs/TRADING-2577-01/draft/`。这些是数据入口正确性证据，不是投资结论。
