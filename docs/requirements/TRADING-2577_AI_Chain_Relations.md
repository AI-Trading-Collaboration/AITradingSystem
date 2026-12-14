# TRADING-2577 AI 产业链关系检验第一批：重现 v0 和两项先行测量（需求）

- 状态：BASELINE_DONE（第一批做完；第 4 到 6 步和每季重跑要另发卡）。TRADING-2577-00 登记了决定号、本需求和任务卡；TRADING-2577-01（C 区）加数据入口、窗口条目和登记册（第 3、4 节），不变量 79–81；-01 发布在 main 770e56f5（2026-12-14），电脑上 `fetch`、`check` 当天各跑一次：快照 `acr-ab1d567ca08d`，`check` PASS，`fund_guard` 对上 278/177/101；-02（B 区）分析模块（第 5 节）发布在 main 7d3c4ed4（2026-12-14），电脑上 `check`、`run` 各一次：第 1 步 42 行验收 41 行对上，v0-8（规则 8）秩相关 0.1023 对参考 0.069 没对上，第 2、3 步按设计跳过；-03（B 区）照 Baker 2026-12-14 16:17 JST 在卡上选的「查并列再跑2、3步」改规则 8 的验收（下面第 5 节最后一条），发布在 main 5e04710d（2026-12-14），电脑上 `check`、`run` 再各一次：规则 8 并列 7 组、排法 256 种，3 种对上（c = 21，匹配本身弱；电脑上的默认排序正好对上），三步都重现，判定和 v0 的 43 条逐条相同；-04（记录批）把汇总记进 `research/_ai_chain_relations/batch1-results.md`。
- 性质：研究，只印。重现别人已经算过的数，不产出新的证据，不改任何仓位。production_effect=none；broker_action=none。

## 1. Owner decision

`owner_decision:TRADING-2577:2026-12-11:ai_chain_relations_batch1`：Baker 2026-12-11 16:49 JST 交来需求说明「AI 产业链的关系检验」（10 条原则、R1–R9、第一批六步、结果格式 `relation-evidence/0`、七个问题）和参考材料：他自己的系统（朝凪）那边 12-11 写死的 30 条规则（v0）、它的结果，和两项先行测量（M1：涨跌拆成四部分；M2：买家财报日上游动不动）。2026-12-11 17:01:20 JST（08:01:20Z）他在卡「开不开 AI 产业链关系检验的第一批(重现第 1 到 3 步)?」上选「开,登记进公开仓库」，选项原文：「写需求、审查,pi 写三个包,PC 采集和运行各一次;登记册和汇总照惯例进公开的 AITradingSystem 仓库。」

这句话批了：第 1 到 3 步的需求、审查、包、电脑上采集一次和运行一次、登记册和汇总进公开仓库。没批：买数据；第 4 到 6 步（换因变量、其余链路、补指引）；每季重跑（R9，以后另发卡）；韩国 DART；任何买卖或仓位用途。台湾交易所和 mopsov 的页面永远不用脚本取。

这不是 QQQ 课题：「QQQ 只用 QQQ 和纳指 100」的规矩不适用，它也不进 QQQ 的窗口、`question_windows`、前瞻账本和 `research/families.md` 的 QQQ 家族台账（那里以后只加一行指针）。它也不是研究循环第 8 期的题，循环线程在 12-25 的第 9 期续期卡上知道它。

## 2. 三个问题（都是重现）

1. 第 1 步：同一份朝凪导出 `fund.json`，仓库里的新代码能不能把 v0 的 43 个结果（41 个方向、2 个幅度）算出来？
2. 第 2 步：用 FMP 的价格，能不能重现 M1 的四部分占比（RSP 口径为主，SPY 口径并排）？
3. 第 3 步：用 FMP 的价格和 SEC 的申报时间，能不能重现链路 1 的价格这一段（M2a、M2b 和事后加的两种对照）？

照 Baker 的原话「按下面的顺序做，前一步对不上就先不做后一步」：一个 `run` 里按顺序算，第 1 步重现了才算第 2 步，第 2 步重现了才算第 3 步；没重现那一步之后的写 `skipped`。三步读的都是 12-11 已经看过的历史，所以第一批只回答「代码对不对」：重现成功也不升格任何一条，历史上的结论最高 B 级，A 级只能来自往前记的预测（R9）。

## 3. 数据入口（-01，C 区）

- 模块 `src/ai_trading_system/research_data/ai_chain_relations.py`，规格 `config/research/research_ai_chain.yaml`。本机快照 `acr-<清单 sha256 前 12 位>`，在状态根的 `data/raw/research/ai_chain_relations/` 下，带清单和 `LATEST`。命令 `fetch`（全部内容在内存里准备好以后才写文件）和 `check`（只印汇总）。
- 顺序：先取 21 家公司的 SEC submissions（两家带旧编号，共 23 个）并核对名字，全部核过才取 FMP 价格、拷 `fund.json`；名字不对就停，什么都不写。
- 价格：朝凪链路表的 35 只（buyer、server、chip、mem、net、fab、dc 七层），加 SPY、RSP、SMH、QQQ，共 39 只；FMP 含分红和拆股调整的收盘价，`2016-06-01` 起，到 `2026-12-10` 为止，FMP 给多少存多少。`check` 每只印第一天、最后一天、行数、缺口和绝对值最大的三个日收益的日期，不印价格。
- SEC：8-K、8-K/A、10-Q、10-K、10-QT、10-KT，申报日在 2016-09-01..2026-12-10；事件只认带 2.02 的 8-K。`check` 只印次数。
- `fund.json`：Baker 12-11 17:13 JST 冻结的副本 `data/raw/research/ai_chain_relations/hold/fund-2026-12-11.json` 按字节拷进快照、记 sha256，不解析、不改写。`check` 只数次数（`fund_guard`：v0 读的是 278 次、2025 年及以前 177 次、2026 年 101 次）。对不上就不跑第 1 步，按第 2 节的顺序第 2、3 步也不算，发卡给 Baker 三个选项。
- 窗口：`config/research/research_window_registry.yaml` 加 `ai_chain_2017_2026_seen`（2017-01-03..2026-12-10，回看从 2016-06-01，`owner_print_only`，`once_per_owner_decision`，`blocked_usage` 照现有的打印窗口抄全：详细需求列的七项，加上现有条目都有的 `broker_order`，共八项）。它不进 `primary_research_window_policy.yaml` 的任何 `question_windows`（守门测试）；规格自己写窗口号和决定号，采集只认这一个窗口和这一个决定号。
- 不进仓库、不外传、不给外部模型：`fund.json` 副本、价格、申报列表、每次财报一行的表、每天的拆分。

## 4. 登记册（-01，C 区）

`research/_ai_chain_relations/prereg.yaml`（`research/*/prereg.yaml` 在 C 区；目录名用下划线开头，评估台和研究进展页不把它当评估台的题）。登记日期就是它进 main 的提交日期。

- 头：决定号、本需求、`frozen_by_chaonagi: 2026-12-11`、`seen: true`；定义 = v0 的规则文字加差异表 D1–D12（参考数是脚本算的，规则文字和脚本不一致的地方照脚本）。
- 范围：AI 周期的关系只用 2023-01-01 以后下结论，之前只作对照；历史上的结论最高 B 级；最后由往前记的预测确认。
- 族：`earnings-direction` 看过 46 次（朝凪报告的 41 次 + 脚本多跑的 5 次，按 46 校正）；`earnings-size` 2 次；`earnings-fact` 3 次（报告过 1 次；只登记，`pending`）；`chain-price`（M2a、M2b）2 次；事后分组只算线索，列在 `post_hoc_looks`，不计次数。M1 是描述，不进族。
- 判定（跑前写死）：`pending`（这一批不跑的，第一批是 `earnings-fact` 三条）→ `untestable`（作废或缺数据）→ `evidence`（族内 Holm 校正后 p < 0.05 且两段方向一致）→ `lead`（没校正 p < 0.05、两段一致）→ `none` 加注（没校正 p < 0.05 但两段相反）→ `none`（p ≥ 0.05 且能检出的效应不大于事先说好的大小）→ `untestable`（能检出的效应大于那个大小）。范围或分段是看过同一批数据以后才定的（M2a、M2b），历史上最多 `lead`。指引毛利率的口径不一，用到它的都作废（规则 12、18、19，多跑的 `v0x-gmsurp-med-react`，事实段的 `v0f-guidedgm-gm`），作废的照样算在次数里。

## 5. 分析（-02，B 区）

`src/ai_trading_system/research_probes/ai_chain_batch1.py`（`check` 和 `run`），钉住快照 `acr-ab1d567ca08d`、`fund.json` 的 sha256 和 12-14 `check` 印的 FMP 第一天（不一样就不跑）。

- 上市日表（模仿 Yahoo 从现主体上市那天才有日线，第 2、3 步用）：SNDK 2025-02-24、CEG 2022-02-02（去掉 FMP 的 when-issued 那几天）；NBIS、ARM、CRWV、IREN 在 FMP 上本来就从上市日起，截不截一样；DELL 不截（参考定时的 791 次财报要 DELL 2017–18 年的日线，说明 Yahoo 也带着 2016-08-17 起的历史；需求凭记忆写的 2018-12-28 不用，`check` 两种都数）；VST、COHR 不截。VRT 第 2 步截到 2020-02-10，第 3 步主读数不截（截的只印）。
- 参考数在 `research/_ai_chain_relations/batch1_reference.json`：朝凪 `evidence-v0.json` 的 43 行统计量（只有统计量，没有数据行）和第 2、3 步的参考读数，sha256 钉在模块里。v0 的 p 印到小数点后 5 位或 3 位有效数字，p 的容差取「相对 1e-4」和「最后一位的一半」里大的那个。
- `check` 只数次数（不算任何收益）；`run` 一次三步，前一步没重现后面写 `skipped`；某一步出错照记 `not_reproduced` 和错误，不重跑。
- 规则 8 的验收（TRADING-2577-03，2026-12-14 改，-02 的 run 没对上以后；修订全文在项目文件 `knowledge/claude/research-review/ai-chain-relations-batch1-rule8-amendment-2026-12-14.md`）：原来「命中数和参考差不超过并列次数算重现」换成一个检验。v0_build 第 85 行用 pandas 默认的不稳定排序按日期排一次，第 91 行取窗口里排最后的同层那一行，同一天同一层有几家时谁排最后看那台机器；所以把每个（日期，层）并列组的先后都试一遍（每组只需「排最后、倒数第二」这一对，按各行取到的值去重，各组相乘，多于 100,000 种不试），某一种让 v0-8 的命中数、两段次数和命中率、p、秩相关都落在原来的容差里才算重现，报告写「靠并列取法」和是第几种；一种也没有就记成代码问题，第 2、3 步不跑。容差一律不动。另印全部排法的命中数和秩相关的范围、稳定排序和本机 pandas 默认排序的读数（只印）、c（除秩相关外都对上、秩相关在参考 ±0.01 以内的种数）和 c/20，c ≥ 2 写「匹配可能是巧合」。结果写新文件 `2026-12-10-batch1-r2.json`；`latest.json` 只在它是 -02 写的那份（sha256 58386ecb…）时换成新的；-02 的 `2026-12-10-batch1.json` 不动。

- 第 1 步：照参考脚本的算法重写 30 条规则（差异 D1–D12 逐条测）；验收是 43 行的次数和两段次数完全相同（规则 8 见本节上一条），命中率、p、秩相关在容差内。
- 第 2 步：按段顺序回归（大盘、去掉大盘的 35 只平均、去掉前两样的同层平均、剩下的是公司自己），RSP 和 SPY 两种口径，六行 24 格对参考读数。
- 第 3 步：四家买家正式财报的反应日，上游 27 只减 RSP 的绝对值对前 60 日；同号比例对平常日；两种事后对照；对参考读数。
- 结果文件 `outputs/relation_evidence/2026-12-10-batch1.json` 和 `latest.json`（`relation-evidence/0`，加 `run.status`），`.gitignore` 加这个目录；中文报告和明细只留本机。
- 跑完以后一个记录批把汇总放进 `research/_ai_chain_relations/`，`research/families.md` 加一行指针。

## 6. 批次和验收

1. **TRADING-2577-00（记录）**：本需求、任务卡、`roadmap.yaml` 一条里程碑。验收：`tools/tasks.py check` 过。
2. **TRADING-2577-01（C 区，pi 写数据入口）**：第 3、4 节。验收测试（合成数据，Claude 先写）：规格的校验（39 只、层和名单逐字、窗口号和决定号写死）；窗口条目在、不进任何 `question_windows`；SEC 分页；名字不对在写文件和取 FMP 以前停；`data_end` 以后不落盘；`fund.json` 按字节拷、哈希对；`fund_guard` 和 `quarters` 缺季的家数数对；`check` 只数 8-K、不印价格和日期列表；登记册的 46 条 id、四个族的次数、作废的四条、`set_after_look`、判定字段齐全。决定记录（Baker 运行一次 `approve.ps1`）的 `c_paths`：规格、窗口登记表、数据入口模块、登记册。
3. 电脑上 `fetch` 一次、`check` 一次，回报汇总。
4. **TRADING-2577-02（B 区，pi 写分析模块）**：第 5 节，验收测试在包里；发布以后电脑上 `check` 一次、`run` 一次。

详细需求在项目文件 `knowledge/claude/research-review/ai-chain-relations-batch1-requirements-2026-12-11.md` v0.2（复盘线程「研究复盘 11-14」审过：照改就打包）。

production_effect=none；broker_action=none。
