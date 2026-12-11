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

预期：30 个测试全部 `OK`，端到端约 8 秒（预算 80 秒），结果末尾打印
`失败 0 | 错误 0`。多进程用例会真实 `spawn` 子进程，模拟 `SIGKILL` 崩溃，
并在“已搬入部分素材、正等待读取下一个文件”处暂停备份。

> `-I` 是隔离模式，忽略环境变量与当前目录中的同名模块，避免被植入的
> `json.py` 之类文件干扰。不加 `-I` 也可以运行：`python3 run_tests.py`。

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
此外回收还会清扫对象目录里没有登记行的游离文件与 `.tmp-*` 半成品，保证库内
普通文件总长只由“可见文件 + 活作业所需去重素材”决定（预算：8 个源文件 /
64 MiB 素材下，回收后多余占用不超过 8 MiB）。

### 5. 多进程并发、租约与强制结束

- SQLite WAL + `busy_timeout`；库级 `fcntl` 文件锁：备份/恢复**仅在发布
  单个对象或原子提交清单的瞬间**短暂持共享锁，回收与启动清理持**排他锁**。
  因此一份备份即使停下来等待下一个源文件，也不会拖住回收；进程被 `SIGKILL`
  时内核自动释放全部锁。
- **在途作业租约**：受理备份/恢复即在本进程取得 `meta/jobs/<id>.lock` 上的
  内核 flock。进程被 `SIGKILL`/`SIGTERM` 时租约立即释放；被 `SIGSTOP` 暂停
  但仍存活时租约继续有效。回收据此**无需等待心跳过期**即可判定作业是否已死：
  - 仍存活（含被暂停）→ 视为活作业，其已搬入素材被钉住、绝不回收，之后可按
    **原版本号**继续完成；
  - 已死 → 立即结束为 `failed`、解除钉住并清理半成品，未提交清单天然不可见，
    其独占素材随本次回收释放。
- 重开库时 `reap_stale_jobs()` 同样先按租约判死，再以心跳年龄兜底处理
  `gc`/`withdraw` 等无租约作业。**已确认**的备份与撤回因已落库而完整保留；
  回收与重开都按最近一次确认的撤回边界恢复历史文件。

## 目录结构

```
snapshelf/
  __init__.py     对外 API 与异常
  errors.py       异常类型
  models.py       数据模型（Job/VersionInfo/FileEntry/...）
  paths.py        相对路径规范化、对象路径、源目录遍历
  locking.py      fcntl 共享/排他文件锁 + 在途作业租约锁
  db.py           SQLite schema、连接、可见性/可达性查询
  storage.py      流式哈希、对象原子发布、核验、回收删除
  library.py      核心库（备份/恢复/撤回/回收/崩溃清理）
  cli.py          命令行入口
tests/
  test_snapshelf.py  30 个端到端测试（含多进程、暂停备份与崩溃恢复）
  _workers.py        多进程测试 worker
run_tests.py        一条命令的测试入口
demo.py             制图工作站场景演示
requirements.txt    仅声明 Python 版本，无第三方依赖
```

## 测试夹具说明

测试不依赖外部服务，全部使用 `tempfile.mkdtemp()` 自建临时库与素材目录，
进程退出后由系统回收临时文件。多进程用例通过 `multiprocessing` 的 `spawn`
方式启动子进程，在“受理后、搬运前”调用 `os._exit()` 硬退出；另有 worker 在
“搬完部分文件、等待下一个文件”处暂停甚至被 `SIGKILL`，真实模拟进程被强制
结束与回收判活的场景。
