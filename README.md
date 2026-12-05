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

预期：全部测试 `OK`（原 22 个端到端用例 + `tests/test_gc_ledger.py` 的 9 个
回收台账/强杀用例，共 31 个），端到端约 9–11 秒（预算 80 秒），结果末尾打印
`失败 0 | 错误 0`。多进程用例会真实 `spawn` 子进程并模拟 `SIGKILL` 崩溃。

> `-I` 是隔离模式，忽略环境变量与当前目录中的同名模块，避免被植入的
> `json.py` 之类文件干扰。不加 `-I` 也可以运行：`python3 run_tests.py`。

只跑回收台账强杀验收夹具（含真实 `SIGKILL` 子进程，约 2 秒）：

```bash
python3 -I acceptance_gc_ledger.py
```

该脚本在 80 秒预算内验收：中断回收按作业号查账、删除/缺失分类、按删除当时
长度计费、重开补账幂等、同内容被另一已开库进程重备份后旧账准确且新备份可恢复。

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
python3 snapshelf/cli.py --lib ./snaplib gc-jobs
python3 snapshelf/cli.py --lib ./snaplib gc-show --job 7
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

### 3. 恢复不交付半成品

- 恢复只能落到**全新目录**，目标已存在直接报错。
- 先核验本版本全部可见文件所需的有效载荷（存在性 + 尺寸 + SHA-256），
  任一损坏都在创建任何输出前抛 `PayloadCorrupted`，异常里带每个损坏文件的
  相对路径、版本、对象哈希与原因。
- 数据先复制到同级**暂存目录**，全部就绪后用一次 `os.replace` 原子发布。
- 发布前后都核验撤回边界；若撤回在发布瞬间落库，会撤下成品、按最新可见集
  重建并重试，保证“撤回生效后磁盘上不会留下含该路径的成品目录”，作业可失败后重跑。
- 内容寻址下，引用同一损坏对象的所有版本都会拒绝交付；**不引用**该对象的
  版本仍可正常恢复。用完好源文件重新备份会自动修复被标记损坏的对象。

### 4. 去重与回收

有效载荷按 SHA-256 分两片存于 `objects/xx/<hash>`，同内容物理上只有一份，
经同目录临时文件 + 原子重命名发布。回收在排他锁下计算两类可达对象：

1. 所有当前**可见**清单条目引用的对象；
2. 在途（`accepted`/`running`）作业通过 `job_pins` 钉住的对象。

只删除两者都不包含的对象，因此可见文件与进行中的备份/恢复所需内容都不会被释放。

#### 4.1 回收账目：按作业号可查、强杀可补、重复不计数

每次回收都是一个普通 `gc` 作业（`jobs.id` 即作业号；也可先 `begin_gc()`
受理、再 `complete_gc(job_id)` 执行，便于注入强杀夹具）。每个被处理的对象在
`gc_deletions` 台账中按 `(gc_job_id, sha256)` 留一条独立、自动提交的账目：

- `deleted`：确实执行了 `unlink`。`size` 是删除前 `stat` 到的**载荷文件
  当时长度**（不是 `objects.size` 登记值；文件被追加篡改也按实际长度计费），
  释放字节 `freed_bytes` 只累加这类条目；
- `missing`：处理到该对象时文件在**处理前就已缺失**，只登记分类与登记长度，
  不计入释放；
- `not_deleted`：中断后对账确认删除意图写下了但 `unlink` 未发生；
- `pending`：删除意图已落库（含当时长度与文件身份 `inode`+`mtime_ns`）、
  终态尚未闭合。

删除顺序为「stat 测量 → 写 `pending` 意图并提交 → `os.unlink` → 清
`objects` 登记行 → 置 `deleted` 终态」，所以进程在任意时刻被 `SIGKILL`，
重开库时 `reap_stale_jobs()` 都会在排他锁内对账遗留的 `pending`：

- 路径已不存在 → 补记 `deleted`，字节取意图中记录的当时长度；
- 路径存在且文件身份一致 → 原文件从未被删，记 `not_deleted`；
- 路径存在但身份不同 → 原对象已被本作业删除，同哈希内容随后被**另一个已开库
  进程**重新备份发布；旧账仍准确记为该作业的 `deleted`，而新文件与新登记行
  绝不被对账误删，新备份照常可恢复。

对账只把 `pending` 改写为终态，已终态条目永不改写；重复重开、重复查询都得到
同一份结果，不会重复计数。查询 API 与 CLI 全部只读 `jobs`/`gc_deletions`/
`files` 表（`relpaths` 提示来自清单表），**不扫描对象目录**：

```python
report = lib.garbage_collect()          # report.job_id / deleted_objects /
                                        # missing_objects / freed_bytes / records
detail = lib.get_gc_report(report.job_id)   # 正常完成与中断对账后的回收均可查
detail.deleted      # (GcObjectRecord(sha256, size, outcome='deleted', relpaths=...), ...)
detail.missing      # 处理前就缺失的对象
detail.freed_bytes  # 仅按实际删除文件当时长度求和
for r in lib.list_gc_reports(): ...
lib.list_gc_objects(job_id)
```

```bash
python3 snapshelf/cli.py --lib ./snaplib gc          # 输出回收作业号
python3 snapshelf/cli.py --lib ./snaplib gc-jobs     # 所有回收作业摘要
python3 snapshelf/cli.py --lib ./snaplib gc-show --job 7
```

### 5. 多进程并发与强制结束

- SQLite WAL + `busy_timeout`；库级 `fcntl` 文件锁：备份/恢复搬运持**共享锁**
  可并发，回收与启动清理持**排他锁**。进程被 `SIGKILL` 时内核自动释放锁。
- 重开库时 `reap_stale_jobs()` 把心跳过期的在途作业判为孤儿：备份作业标记失败
  （未提交清单天然不可见），恢复作业删除暂存目录及带本作业标记的交付目录，
  回收作业对账 `gc_deletions` 中遗留的 `pending` 条目、补记强杀前已发生的删除，
  并清理未完成的 `.tmp-*` 对象。**已确认**的备份与撤回因已落库而完整保留。
  生产默认孤儿阈值 30 秒（`stale_age` 可调）；即使强杀后立即以默认阈值重开，
  只要存在 `pending` 台账条目，启动对账也会在排他锁内当场闭合（见 4.1）。

## 目录结构

```
snapshelf/
  __init__.py     对外 API 与异常
  errors.py       异常类型
  models.py       数据模型（Job/VersionInfo/FileEntry/GcJobReport/...）
  paths.py        相对路径规范化、对象路径、源目录遍历
  locking.py      fcntl 共享/排他文件锁
  db.py           SQLite schema（含 gc_deletions 回收台账）、连接、可见性/可达性查询
  storage.py      流式哈希、对象原子发布、核验、回收删除
  library.py      核心库（备份/恢复/撤回/回收台账/崩溃清理/账目查询）
  cli.py          命令行入口（gc / gc-jobs / gc-show）
tests/
  test_snapshelf.py  22 个端到端测试（含多进程与崩溃恢复）
  test_gc_ledger.py  9 个回收台账测试（含真实 SIGKILL 强杀夹具与同内容重备份）
  _workers.py        多进程测试 worker（备份/恢复强杀、GC 强杀、重备份）
run_tests.py          一条命令的测试入口（自动发现 tests/test_*.py）
acceptance_gc_ledger.py  回收强杀验收夹具入口（80 秒预算，实测约 2 秒）
demo.py             制图工作站场景演示
requirements.txt    仅声明 Python 版本，无第三方依赖
```

## 测试夹具说明

测试不依赖外部服务，全部使用 `tempfile.mkdtemp()` 自建临时库与素材目录，
进程退出后由系统回收临时文件。多进程用例通过 `multiprocessing` 的 `spawn`
方式启动子进程，并在“受理后、搬运前”调用 `os._exit()` 硬退出，真实模拟
进程被强制结束的场景。

回收强杀夹具（`tests/_workers.py::gc_kill_after_deleted`）走真实的
`begin_gc`/`complete_gc` 路径：子进程受理回收并把作业号写入 ready 文件，
在精确处理完 2 个对象、台账终态已提交的回调点调用
`os.kill(os.getpid(), SIGKILL)`（父进程观测到 `exitcode == -9`）。随后另一个
`spawn` 子进程（先于强杀打开库实例、一直待命）在信号后用同一份源目录重新备份
相同内容；主进程重开库触发对账，再按作业号查询旧账、重复重开比对、恢复新
版本并执行一次新回收验证引用保护。`pending` 意图的三个对账分支（已删未记账 /
未 unlink / 同内容被重发布导致身份变化）由 `test_gc_ledger.py` 中确定性用例
直接构造现场覆盖。
