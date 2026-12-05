# snapshelf — 本地快照库

面向制图工作站的**本地、内容寻址、多进程安全**快照库。每次出图前备份素材；
误收临时文件后，可按相对路径从历史快照撤回，并在之后用**同一路径**备份修订件。

- 纯 Python 标准库实现，无第三方依赖，不访问任何外部服务。
- 支持：备份、列版本/文件、按版本恢复到**新目录**、按相对路径撤回、垃圾回收。
- 相同内容在库里物理上只保留**一份**有效载荷（SHA-256 内容寻址）。

## 环境要求

- Python ≥ 3.10（开发与测试环境为 Python 3.11，Linux）。
- 仅使用标准库：`sqlite3`、`fcntl`、`hashlib`、`multiprocessing` 等，无需 `pip install`。

## 一条测试命令

在项目根目录（本目录）执行：

```bash
python3 -I run_tests.py
```

预期：29 个测试全部 `OK`，端到端约 8–12 秒（预算 80 秒），结果末尾打印
`失败 0 | 错误 0`。多进程用例会真实 `spawn` 子进程并模拟 `SIGKILL` 崩溃。

其中专门覆盖本次修正的交错与强杀恢复：

- `test_interleaved_cli_withdraw_while_restore_paused_never_shows_path`：
  恢复搬运在检查点暂停（仍持共享锁）时，另一进程用**正常 CLI** 确认撤回；
  监视线程全程扫描目标目录，被撤回文件**从未在目标中出现，连一瞬间都没有**；
  放行后恢复以撤回后的可见集成功交付。
- `test_inprocess_withdraw_during_paused_restore_pruned_before_publish`：
  同进程线程交错，验证发布屏障在改名前剔除命中路径。
- `test_withdraw_after_delivery_keeps_product_and_survives_reopen`：
  完整目录先交付后，撤回只影响库内可见性；关闭重开后成品原样保留。
- `test_restore_never_overwrites_target_created_during_transport`：
  恢复期间被后来创建的同名目标（含**空目录**）不会被 `renameat2(NOREPLACE)`
  覆盖，用户目录原样保留，换路径可重跑。
- `test_killed_undelivered_restore_cleans_stage_keeps_user_dir`：
  强杀于发布前 → 重开清理本次暂存、作业判失败可重跑；强杀后用户自建的
  同名目录（含文件与空子目录）保留。
- `test_killed_after_publish_reconciles_delivery_and_keeps_product`：
  强杀于"已发布、未提交"窗口 → 重开凭交付凭据核验目录，把作业对账为
  `committed` 并保留成品，作业状态/清单文件数与目录实际内容一致。
- `test_asset_named_like_internal_marker_delivered_by_original_name`：
  素材与内部作业标记同名时按原名交付；API 计数与 CLI 报告的文件数都等于
  磁盘实际文件数。

> `-I` 是隔离模式，忽略环境变量与当前目录中的同名模块，避免被植入的
> `json.py` 之类文件干扰。不加 `-I` 也可以运行：`python3 run_tests.py`
> （或 `python3 -m unittest discover -s tests`）。

## 快速上手（库 API）

```python
from snapshelf import SnapshotLibrary

lib = SnapshotLibrary("./snaplib")          # 不存在则自动建库

# 1. 备份（也可拆成 begin_backup / complete_backup 两阶段）
result = lib.backup_directory("./assets")
version = result.version

# 2. 列出版本与某版本当前可见文件
for v in lib.list_versions():
    print(v.version, v.visible_files, v.hidden_files)
for f in lib.list_files(version):
    print(f.relpath, f.size, f.sha256)

# 3. 误收临时文件后，按相对路径撤回（立即确认，不等待任何数据搬运）
lib.withdraw("textures/scratch.tmp")

# 4. 同一路径放修订件，再次备份——版本号继续递增，历史版本与其他文件不受影响
lib.backup_directory("./assets")            # 新版本里该路径照常可见

# 5. 恢复到一个“尚不存在”的新目录（绝不覆盖已有目录）
lib.restore_version(1, "./restore-v1")

# 6. 回收：只删“不可见且无在途作业引用”的有效载荷
lib.garbage_collect()
```

## 命令行用法

```bash
python3 snapshelf/cli.py --lib ./snaplib backup ./assets
python3 snapshelf/cli.py --lib ./snaplib versions
python3 snapshelf/cli.py --lib ./snaplib files --version 3
python3 snapshelf/cli.py --lib ./snaplib restore --version 3 --dest ./out
python3 snapshelf/cli.py --lib ./snaplib withdraw --path textures/scratch.tmp
python3 snapshelf/cli.py --lib ./snaplib withdrawals
python3 snapshelf/cli.py --lib ./snaplib gc
python3 snapshelf/cli.py --lib ./snaplib jobs
```

也可先 `cd` 到项目根用模块方式：`python3 -m snapshelf.cli ...`。

## 设计与正确性要点

### 1. 受理先于搬运，源目录只读

每次操作先在 SQLite 落一条 `accepted` 作业并**提交**，这一步就是“受理”，
发生在搬运任何字节之前，且立即可被其他进程通过 `list_jobs()` 看到。备份全程
只读取源目录，不修改、不移动、不删除源文件。

### 2. 作业 id 即受理序号，撤回边界是一个整数

`jobs.id` 全库单调递增。撤回墓碑 `tombstones.seq` 直接采用撤回作业 id。
文件 `(version, relpath)` 当前可见，当且仅当**不存在** `seq >= 该版本备份作业 id`
的同路径墓碑：

- 撤回**之前**受理的备份（含撤回之后才提交完成的在途备份）→ 该路径被隐藏；
- 撤回**之后**受理的备份 → 同路径修订件照常可见、可恢复；
- 撤回确认只是一次数据库事务，**不需要**等备份或恢复搬完数据。

可见性判断走复合索引 `idx_tomb_path_seq(relpath, seq)`，只访问该路径自己的
墓碑，成本与无关历史条目数无关（测试用 2000 条无关墓碑验证查询计划不回退为全表扫描）。

### 3. 恢复不交付半成品，撤回与交付按提交顺序线性化

- 恢复只能落到**全新目录**，目标已存在直接报错；发布用
  `renameat2(RENAME_NOREPLACE)` 原子改名，恢复期间被其他进程后来创建的
  同名目标（哪怕只是一个空目录）也会以 `EEXIST` 拒绝，**绝不覆盖**。
- 先核验本版本全部可见文件所需的有效载荷（存在性 + 尺寸 + SHA-256），
  任一损坏都在创建任何输出前抛 `PayloadCorrupted`，异常里带每个损坏文件的
  相对路径、版本、对象哈希与原因。
- 数据先复制到同级**暂存目录** `{dest}.snapshelf-stage-{job_id}`（树内
  不放任何内部标记，作业归属由库内 `meta/restore-receipts/{job_id}.json`
  交付凭据承担，因此素材即使与内部标记同名也按原名交付）。
- 发布屏障是一个 `BEGIN IMMEDIATE` 写事务，与撤回的确认事务互斥；屏障内
  依次完成"撤回边界复核 → 目标占用复核 → 凭据落盘 → 原子不覆盖发布 →
  作业置 committed"。于是两种交错各有唯一确定的结局：
  - **撤回先确认**：屏障复核到新墓碑，在改名**之前**把命中路径从暂存树
    剔除。被撤回文件永远不会出现在目标目录，哪怕一瞬间；恢复仍以撤回后
    的最新可见集成功交付（不需要失败重跑）。
  - **完整目录先交付**：屏障提交在先，之后的撤回只追加墓碑、只影响库内
    可见性，已交付的成品目录不再被任何流程删除或改写；关闭重开后成品
    仍保留。
- 返回的 `delivered_files` 与 CLI 报告的文件数都按成品目录中实际普通
  文件数统计，保证报告与磁盘一致。
- 内容寻址下，引用同一损坏对象的所有版本都会拒绝交付；**不引用**该对象的
  版本仍可正常恢复。用完好源文件重新备份会自动修复被标记损坏的对象。

### 4. 去重与回收

有效载荷按 SHA-256 分两片存于 `objects/xx/<hash>`，同内容物理上只有一份，
经同目录临时文件 + 原子重命名发布。回收在排他锁下计算两类可达对象：

1. 所有当前**可见**清单条目引用的对象；
2. 在途（`accepted`/`running`）作业通过 `job_pins` 钉住的对象。

只删除两者都不包含的对象，因此可见文件与进行中的备份/恢复所需内容都不会被释放。

### 5. 多进程并发与强制结束

- SQLite WAL + `busy_timeout`；库级 `fcntl` 文件锁：备份/恢复搬运持**共享锁**
  可并发，回收与启动清理持**排他锁**。进程被 `SIGKILL` 时内核自动释放锁。
- 普通 CLI（如 `withdraw`）启动时也会尝试一次孤儿清理，但排他锁只短等
  0.5 秒：若有恢复正暂停在搬运/检查点（持有共享锁），本轮跳过清理，撤回
  命令照常快速确认——撤回本身不获取库级文件锁，确认只是一次 SQLite 事务。
- 重开库时 `reap_stale_jobs()` 把心跳过期的在途作业判为孤儿，并对恢复
  作业区分两种现场：
  - **未交付**（无交付凭据或目标未完整发布）：删除本次暂存目录与凭据、
    清理未完成的 `.tmp-*` 对象，作业标记失败；若目标路径上存在目录，
    一律视为用户/其他进程后来创建的同名目录予以**保留**，库可继续重跑。
  - **已交付**（发布改名已完成、作业尚未提交即被强杀）：凭
    `meta/restore-receipts/{job_id}.json` 逐文件核验路径/尺寸/SHA-256，
    与成品目录一致则把作业对账为 `committed`、解除钉住并**保留成品**，
    作业状态与目录内容一致。
  生产默认孤儿阈值 30 秒（`stale_age` 可调）。
- **已确认**的备份与撤回因已落库而完整保留。

## 目录结构

```
snapshelf/
  __init__.py     对外 API 与异常
  errors.py       异常类型
  models.py       数据模型（Job/VersionInfo/FileEntry/...）
  paths.py        相对路径规范化、对象路径、源目录遍历
  locking.py      fcntl 共享/排他文件锁
  db.py           SQLite schema、连接、可见性/可达性查询
  storage.py      流式哈希、对象原子发布、核验、回收删除
  delivery.py     恢复暂存的 NOREPLACE 原子发布、交付凭据与对账核验
  library.py      核心库（备份/恢复/撤回/回收/崩溃清理）
  cli.py          命令行入口
tests/
  test_snapshelf.py  29 个端到端测试（含交错竞态、CLI 并发、多进程与崩溃恢复）
  _workers.py        多进程/检查点/kill 测试 worker
run_tests.py        一条命令的测试入口（自动发现 tests/test_*.py）
demo.py             制图工作站场景演示
requirements.txt    仅声明 Python 版本，无第三方依赖
```

## 测试夹具说明

测试不依赖外部服务，全部使用 `tempfile.mkdtemp()` 自建临时库与素材目录，
进程退出后由系统回收临时文件。多进程用例通过 `multiprocessing` 的 `spawn`
方式启动子进程，并在“受理后、搬运前”或“暂存完成待发布 / 已发布待提交”
检查点调用 `os._exit()` 硬退出，真实模拟进程被强制结束的场景；交错用例
还会在恢复暂停期间以子进程方式运行真实的 `snapshelf/cli.py withdraw`。
