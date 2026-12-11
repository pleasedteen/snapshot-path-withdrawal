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
    sub.add_parser("gc", help="回收不可见且无在途引用的有效载荷")
    sub.add_parser("jobs", help="列出作业（含在途/已终结）")

    # 修订稿（字节范围改底图）
    p_dopen = sub.add_parser(
        "draft-open", help="从已有版本的某个文件（底图）开修订稿"
    )
    p_dopen.add_argument("--version", type=int, required=True, help="底图所在版本号")
    p_dopen.add_argument("--path", required=True, help="底图在版本清单中的相对路径")

    p_dwrite = sub.add_parser(
        "draft-write", help="向修订稿的指定字节偏移写入一段（确认即持久化）"
    )
    p_dwrite.add_argument("--draft", type=int, required=True, help="修订稿 id")
    p_dwrite.add_argument("--offset", type=int, required=True, help="字节偏移")
    src_group = p_dwrite.add_mutually_exclusive_group(required=True)
    src_group.add_argument("--data-file", help="从该文件读取要写入的字节")
    src_group.add_argument("--hex", help="以十六进制给出要写入的字节")

    p_dread = sub.add_parser("draft-read", help="读取修订稿当前内容的一个区间")
    p_dread.add_argument("--draft", type=int, required=True)
    p_dread.add_argument("--offset", type=int, default=0)
    p_dread.add_argument("--length", type=int, default=None)
    p_dread.add_argument("--out", help="把读到的字节写入该文件（默认输出到 stdout）")

    p_dseal = sub.add_parser("draft-seal", help="封版：生成新的可恢复版本")
    p_dseal.add_argument("--draft", type=int, required=True)

    p_dabort = sub.add_parser("draft-abort", help="废弃未封版的修订稿")
    p_dabort.add_argument("--draft", type=int, required=True)

    sub.add_parser("drafts", help="列出全部修订稿")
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
        report = lib.garbage_collect()
        print(
            f"回收完成：删除 {report.deleted_objects} 个对象，"
            f"释放 {_human_size(report.freed_bytes)}，"
            f"保留可达对象 {report.reachable_objects} 个"
            f"（在途作业 {report.live_jobs} 个）"
        )
        return 0

    if cmd == "jobs":
        for job in lib.list_jobs():
            extra = f" v{job.version}" if job.version else ""
            print(
                f"#{job.id:<5} {job.kind:<9} {job.state:<10}{extra}"
                f"  {_fmt_ts(job.created_at)}  {job.detail}"
            )
        return 0

    if cmd == "draft-open":
        draft = lib.open_draft(args.version, args.path)
        print(
            f"修订稿已开：draft={draft.id} 边界seq={draft.job_id} "
            f"底图 v{args.version}:{args.path}（{draft.size} 字节）"
        )
        return 0

    if cmd == "draft-write":
        if args.data_file:
            with open(args.data_file, "rb") as fh:
                data = fh.read()
        else:
            data = bytes.fromhex(args.hex or "")
        ack = lib.write_draft(args.draft, args.offset, data)
        print(
            f"写入已确认：patch_seq={int(ack)} draft={args.draft} "
            f"offset={args.offset} length={len(data)}"
        )
        return 0

    if cmd == "draft-read":
        data = lib.read_draft(args.draft, args.offset, args.length)
        if args.out:
            with open(args.out, "wb") as fh:
                fh.write(data)
            print(f"已读出 {len(data)} 字节到 {args.out}")
        else:
            sys.stdout.buffer.write(data)
        return 0

    if cmd == "draft-seal":
        result = lib.seal_draft(args.draft)
        print(
            f"封版完成：draft={args.draft} -> 新版本 v{int(result)}"
            f"（边界seq={result.job_id}，路径={result.relpath}，"
            f"结果sha256={result.sha256[:16]}…）"
        )
        return 0

    if cmd == "draft-abort":
        lib.abort_draft(args.draft)
        print(f"修订稿 {args.draft} 已废弃（不产生新版本）")
        return 0

    if cmd == "drafts":
        drafts = lib.list_drafts()
        if not drafts:
            print("（暂无修订稿）")
        for d in drafts:
            sealed = f" -> v{d.sealed_version}" if d.sealed_version else ""
            print(
                f"draft={d.id:<4} {d.state:<7} 边界seq={d.job_id:<5} "
                f"底图 v{d.base_version}:{d.relpath} ({d.base_size}B)"
                f" 补丁 {d.patch_count} 笔 / 累计 {d.patched_bytes}B{sealed}"
                f"  {_fmt_ts(d.created_at)}"
            )
        return 0

    raise SnapShelfError(f"未知命令: {cmd}")


if __name__ == "__main__":
    sys.exit(main())
