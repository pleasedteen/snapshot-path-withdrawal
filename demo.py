#!/usr/bin/env python3
"""制图工作站场景演示：备份 → 误收临时文件 → 撤回 → 同路径修订件 → 回收 → 恢复。

运行（在项目根目录）：
    python3 -I demo.py
所有产物都放在系统临时目录下的独立文件夹中，不触碰任何真实素材。
"""

from __future__ import annotations

import os
import sys
import tempfile

# 允许直接以脚本方式运行。
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from snapshelf import SnapshotLibrary  # noqa: E402


def main() -> None:
    work = tempfile.mkdtemp(prefix="snapshelf-demo-")
    source = os.path.join(work, "assets")
    library = os.path.join(work, "snaplib")
    os.makedirs(os.path.join(source, "textures"))

    def put(rel: str, data: bytes) -> None:
        path = os.path.join(source, rel)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as fh:
            fh.write(data)

    print(f"工作目录: {work}\n")

    # 1) 第一次出图前备份素材。
    put("textures/wood.png", b"WOOD" * 50)
    put("scenes/room.scn", b"scene-v1")
    lib = SnapshotLibrary(library)
    v1 = lib.backup_directory(source).version
    print(f"[备份] 版本 v{v1}：{[f.relpath for f in lib.list_files(v1)]}")

    # 2) 误收一个临时文件，随后又做了一次备份。
    put("textures/scratch.tmp", b"temporary")
    v2 = lib.backup_directory(source).version
    print(f"[备份] 版本 v{v2}：{[f.relpath for f in lib.list_files(v2)]}")

    # 3) 按相对路径撤回临时文件：确认立即生效，不等任何搬运。
    w = lib.withdraw("textures/scratch.tmp")
    print(f"[撤回] seq={w.seq} 路径={w.relpath}（对撤回前受理的所有版本生效）")
    print(f"        v1 可见: {[f.relpath for f in lib.list_files(v1)]}")
    print(f"        v2 可见: {[f.relpath for f in lib.list_files(v2)]}")

    # 4) 同一路径放修订件，下次备份照常处理（版本号继续递增，其他文件不动）。
    put("textures/scratch.tmp", b"revised-final")
    v3 = lib.backup_directory(source).version
    print(f"[备份] 版本 v{v3}：{[f.relpath for f in lib.list_files(v3)]}")

    # 5) 回收：释放只被隐藏条目引用、且无在途作业使用的有效载荷。
    report = lib.garbage_collect()
    print(
        f"[回收] 删除 {report.deleted_objects} 个对象，"
        f"保留可达对象 {report.reachable_objects} 个"
    )

    # 6) 各版本恢复到全新目录，核验内容。
    for version in (v1, v2, v3):
        dest = os.path.join(work, f"restore-v{version}")
        result = lib.restore_version(version, dest)
        files = []
        for dirpath, _d, names in os.walk(dest):
            for name in names:
                files.append(os.path.relpath(os.path.join(dirpath, name), dest))
        print(f"[恢复] v{version} -> {dest}，交付 {result.delivered_files} 个: {sorted(files)}")

    print("\n演示完成。检查以上目录可验证：撤回路径从未出现在恢复成品中。")


if __name__ == "__main__":
    main()
