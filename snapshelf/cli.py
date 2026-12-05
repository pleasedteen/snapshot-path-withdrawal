"""snapshelf 命令行入口。

示例
====
::

    python3 -m snapshelf.cli --lib ./snaplib backup ./素材目录
    python3 -m snapshelf.cli --lib ./snaplib versions
    python3 -m snapshelf.cli --lib ./snaplib files --version 3
    python3 -m snapshelf.cli --lib ./snaplib restore --version 3 --dest ./恢复目录
    python3 -m snapshelf.cli --lib ./snaplib withdraw --path scenes/temp.tmp
    python3 -m snapshelf.cli --lib ./snaplib gc
    python3 -m snapshelf.cli --lib ./snaplib jobs
"""

from __future__ import annotations

import argparse
import os
import sys
import time

# 支持直接以脚本方式运行（python3 /path/to/cli.py）：把项目根加入 sys.path。
if __package__ in (None, ""):
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    from snapshelf.errors import PayloadCorrupted, SnapShelfError
    from snapshelf.library import SnapshotLibrary
else:
    from .errors import PayloadCorrupted, SnapShelfError
    from .library import SnapshotLibrary


def _human_size(num: int) -> str:
    units = ["B", "KB", "MB", "GB", "TB"]
    value = float(num)
    for unit in units:
        if value < 1024 or unit == units[-1]:
            return f"{value:.1f}{unit}" if unit != "B" else f"{int(value)}B"
        value /= 1024
    return f"{num}B"


def _fmt_ts(ts: float) -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ts))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="snapshelf", description="本地内容寻址快照库（备份/恢复/撤回/回收）"
    )
    parser.add_argument("--lib", required=True, help="快照库目录")
    parser.add_argument(
        "--stale-age",
        type=float,
        default=30.0,
        help="启动时判定在途作业为孤儿的心跳年龄秒数（默认 30）",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_backup = sub.add_parser("backup", help="备份一个目录（受理后搬运）")
    p_backup.add_argument("source")

    sub.add_parser("versions", help="列出已确认版本")

    p_files = sub.add_parser("files", help="列出某版本当前可见文件")
    p_files.add_argument("--version", type=int, required=True)

    p_restore = sub.add_parser("restore", help="恢复版本到全新目录")
    p_restore.add_argument("--version", type=int, required=True)
    p_restore.add_argument("--dest", required=True)

    p_withdraw = sub.add_parser("withdraw", help="按相对路径撤回")
    p_withdraw.add_argument("--path", required=True)

    sub.add_parser("withdrawals", help="列出撤回记录")
    p_gc = sub.add_parser("gc", help="回收不可见且无在途引用的有效载荷")
    p_gc.add_argument(
        "--job",
        type=int,
        default=None,
        help="复用已受理的回收作业号（配合两阶段 begin_gc 夹具/流程）",
    )
    sub.add_parser("gc-jobs", help="列出所有回收作业及其逐对象账目摘要")
    p_gc_show = sub.add_parser(
        "gc-show",
        aliases=["gc-report"],
        help="按回收作业号查询实际删除/处理前缺失的对象与释放字节",
    )
    p_gc_show.add_argument("--job", type=int, required=True, help="回收作业号")
    sub.add_parser("jobs", help="列出作业（含在途/已终结）")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        with SnapshotLibrary(args.lib, stale_age=args.stale_age) as lib:
            return _dispatch(lib, args)
    except PayloadCorrupted as exc:
        print(f"[载荷损坏] {exc}", file=sys.stderr)
        for rel, ver, sha, why in exc.corrupted:
            print(f"  - {rel}（版本 {ver}，对象 {sha[:12]}…）: {why}", file=sys.stderr)
        return 2
    except SnapShelfError as exc:
        print(f"[错误] {exc}", file=sys.stderr)
        return 1


def _dispatch(lib: SnapshotLibrary, args: argparse.Namespace) -> int:
    cmd = args.command
    if cmd == "backup":
        result = lib.backup_directory(args.source)
        print(f"已确认备份：版本 {result.version}（作业 {result.job.id}）")
        return 0

    if cmd == "versions":
        versions = lib.list_versions()
        if not versions:
            print("（暂无已确认版本）")
        for v in versions:
            print(
                f"v{v.version:<4} {_fmt_ts(v.created_at)}  "
                f"可见 {v.visible_files} 文件 / {_human_size(v.visible_bytes)}"
                f"（隐藏 {v.hidden_files}，清单共 {v.total_files}）"
                f"  源: {v.source}"
            )
        return 0

    if cmd == "files":
        entries = lib.list_files(args.version)
        if not entries:
            print(f"（版本 {args.version} 当前无可见文件）")
        for e in entries:
            print(f"{e.relpath}\t{_human_size(e.size)}\t{e.sha256[:16]}…")
        return 0

    if cmd == "restore":
        result = lib.restore_version(args.version, args.dest)
        print(
            f"已恢复版本 {result.version} 到 {result.target}"
            f"（交付 {result.delivered_files} 个文件）"
        )
        return 0

    if cmd == "withdraw":
        info = lib.withdraw(args.path)
        print(f"撤回已受理并生效：seq={info.seq} 路径={info.relpath}")
        return 0

    if cmd == "withdrawals":
        items = lib.list_withdrawals()
        if not items:
            print("（暂无撤回记录）")
        for w in items:
            print(f"seq={w.seq:<6} {_fmt_ts(w.created_at)}  {w.relpath}")
        return 0

    if cmd == "gc":
        if getattr(args, "job", None) is not None:
            report = lib.complete_gc(args.job)
        else:
            report = lib.garbage_collect()
        print(
            f"回收完成（作业 #{report.job_id}）：删除 {report.deleted_objects} 个对象，"
            f"释放 {_human_size(report.freed_bytes)}，"
            f"处理前已缺失 {report.missing_objects} 个，"
            f"中断未删 {report.not_deleted_objects} 个，"
            f"保留可达对象 {report.reachable_objects} 个"
            f"（在途作业 {report.live_jobs} 个）"
        )
        print(f"  按作业号查询账目：python3 -m snapshelf.cli --lib {args.lib} gc-show --job {report.job_id}")
        return 0

    if cmd in ("gc-jobs", "gc-job-list"):
        reports = lib.list_gc_reports()
        if not reports:
            print("（暂无回收作业）")
        for r in reports:
            print(
                f"#{r.job_id:<5} {r.state:<10} 删除 {r.deleted_objects} / "
                f"缺失 {r.missing_objects} / 未删 {r.not_deleted_objects}"
                f"  释放 {_human_size(r.freed_bytes)}  {_fmt_ts(r.created_at)}"
            )
        return 0

    if cmd in ("gc-show", "gc-report"):
        report = lib.get_gc_report(args.job)
        print(
            f"回收作业 #{report.job_id} 状态={report.state}  "
            f"实际删除 {report.deleted_objects} 个 / "
            f"处理前缺失 {report.missing_objects} 个 / "
            f"中断未删 {report.not_deleted_objects} 个 / "
            f"在途意图 {report.pending_objects} 个"
        )
        print(f"释放字节（仅按实际删除文件当时长度）：{report.freed_bytes} B")
        for rec in report.deleted:
            paths = ",".join(rec.relpaths) if rec.relpaths else "-"
            print(f"  [删除] {rec.sha256[:16]}…  {rec.size}B  引用路径: {paths}")
        for rec in report.missing:
            paths = ",".join(rec.relpaths) if rec.relpaths else "-"
            print(
                f"  [缺失] {rec.sha256[:16]}…  登记 {rec.size}B"
                f"（处理前即不存在，不计释放）  引用路径: {paths}"
            )
        for rec in report.not_deleted:
            print(f"  [未删] {rec.sha256[:16]}…  {rec.size}B（中断时 unlink 未发生）")
        for rec in report.pending:
            print(f"  [在途] {rec.sha256[:16]}…  {rec.size}B（尚未对账闭合）")
        return 0

    if cmd == "jobs":
        for job in lib.list_jobs():
            extra = f" v{job.version}" if job.version else ""
            print(
                f"#{job.id:<5} {job.kind:<9} {job.state:<10}{extra}"
                f"  {_fmt_ts(job.created_at)}  {job.detail}"
            )
        return 0

    raise SnapShelfError(f"未知命令: {cmd}")


if __name__ == "__main__":
    sys.exit(main())
