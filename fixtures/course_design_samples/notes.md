# EpochFS 课程设计标准测试样本说明（notes.md）

> **任务卡**：`WHL-02` 标准化测试输入样本集与预期输出对照清单　·　**负责人**：王洪亮
> **所在目录**：`fixtures/course_design_samples/`
> **关联文档**：《课程设计方案规划书》第 5 章受控实验 1~4、第 6 章 `WHL-02`，以及验收用例 `TC-CD-1` / `TC-CD-4` / `TC-CD-5` / `TC-CD-6` / `TC-CD-8`

本文件同时承担计划书表 1 组 1C 中**“无关说明文档”**的角色：乙会话修改本文件后，甲会话基于 `limit.conf` 登记的测试结论必须保持 `Fresh`（零误报）。因此请勿把本文件加入任何实验脚本的读取依赖路径。

## 1. 目录清单

| 文件 / 目录 | 说明 | 主要使用场景 |
| :--- | :--- | :--- |
| `access_120.log` | 120 行标准访问日志，逐行带行号校验标记 | 表 1 分批读取（100 行 / 120 行）、表 2 流水号 |
| `limit.conf` | 初始配置：`batch_limit = 100`、`timeout_sec = 5` | 表 1 / 表 2 / 表 3 的被改写配置文件 |
| `notes.md` | 本说明文档（无关说明文档） | 表 1 组 1C 零误报验证 |
| `sample_program.c` | 标准样本小程序 C 版（原地覆写 / 临时文件 + rename） | `TC-CD-1` 编译与双保存模式核对 |
| `sample_program.rs` | 标准样本小程序 Rust 版，参数与输出同 C 版 | `TC-CD-1` 编译与双保存模式核对 |
| `save_blocks/block_001.bin` ~ `block_100.bin` | 100 份 4 KiB（4096 B）确定性测试块，共 100 个文件 | 5.4 节 100×4KiB 写合并消融、第 50 次保存后 `cp-50` 恢复（`TC-CD-8`） |
| `save_blocks/SHA256SUMS.txt` | `save_blocks/` 内 100 个块的 `sha256sum` 清单 | 快速校验测试块 |
| `save_blocks/BLAKE3SUMS.txt` | 同上，BLAKE3 摘要清单（`b3sum` 同格式） | 快速校验测试块 |
| `expected_manifest.json` | **预期输出对照清单**（SHA-256 + BLAKE3 + 字节数 + 行数 + 预期状态） | 全部受控实验的逐字节核对 |

## 2. 文件格式约定

所有文本样本统一为 **UTF-8（无 BOM）、LF 行尾、文件末尾保留一个换行**，摘要为小写十六进制（SHA-256 64 位、BLAKE3 默认 256 位输出 64 位）。

### 2.1 `limit.conf`

```ini
# 日志读取配置
batch_limit = 100
timeout_sec = 5
```

- 3 行、共 55 字节；键值格式为 `key = value`，`#` 开头为注释。
- 表 1 第 2 步改写为 `batch_limit = 200`；表 2 中甲写 `150`、乙写 `200`；表 3 的探针内容 `A` / `B` 分别复用 `100` / `200` 两版完整字节（只改第 2 行取值，行数与字节数保持不变）。
- 三版完整文本与摘要见 `expected_manifest.json` 的 `limit_conf_variants`。

### 2.2 `access_120.log`

- 恰好 **120 行**、全程 ASCII，第 `NNN` 行（`001`~`120`）的格式固定为：

```text
[NNN/120] <UTC 时间戳> | <级别> | <会话> | <工具> | <动作> | <路径> | bytes=<字节数> | latency_ms=<毫秒> | #end-NNN
```

- 每行**行首 `[NNN/120]` 与行尾 `#end-NNN` 双标记**，两者必须等于该行的 1 起行号（补零 3 位）；截断、漏行、乱序、半行读取都会立刻暴露。
- 时间戳自 `2026-12-26T09:00:00Z` 起逐行加 1 秒；第 `NNN` 行的字段按确定性规则生成，整份文件无随机性。
- 表 1 中“首批读出 100 行”指第 `001`~`100` 行（见 `expected_manifest.json` 的 `access_120_slices.first_100_lines`）；“读满 120 行”指整份文件。

### 2.3 `save_blocks/`

- 100 个文件、每个恰好 **4096 字节**，按固定随机种子生成，控制组与实验组必须使用同一批字节：

```python
import random

rng = random.Random(20261226)
blocks = [rng.randbytes(4096) for _ in range(100)]
# block_001.bin = blocks[0], block_050.bin = blocks[49], ..., block_100.bin = blocks[99]
```

- 第 50 次保存（1 起计数）写入的就是 `save_blocks/block_050.bin`；`cp-50` 恢复后工作区文件必须与它逐字节一致（4096 / 4096）。
- 第 50 块的字节数与摘要单独列在 `expected_manifest.json` 的 `save_blocks.block_050` 与 `experiments.tc_cd_8_save_100x4k_checkpoint`。

### 2.4 样本小程序（`TC-CD-1`）

C 版与 Rust 版参数、行为、标准输出完全一致，且标准输出**不包含路径 / PID**，因此可以在普通目录与挂载目录、C 与 Rust、两种保存方式之间直接逐字节比对：

```bash
gcc -std=c11 -O2 -Wall -Wextra -o sample_program sample_program.c
rustc --edition 2021 -O sample_program.rs -o sample_program_rs

./sample_program    --mode inplace --output out.txt    # 原地覆写：open(O_TRUNC) -> write -> close
./sample_program    --mode atomic  --output out.txt    # 原子替换：写 out.txt.tmp.<pid> + fsync -> rename
./sample_program_rs --mode atomic  --output out.txt    # 输出与 C 版逐字节一致
```

- 可选参数：`-m/--mode`、`-o/--output`、`-t/--text`（均支持 `--option=value` 写法）、`-h/--help`；默认输出文件 `sample_output.txt`，默认内容 `EpochFS-CourseDesign-Sample-v1\n`（31 字节）。
- 默认内容的 FNV-1a 64 摘要、两种模式的标准输出见 `expected_manifest.json` 的 `sample_program_expected`。
- 在 EpochFS 中，对**已存在受控文件**执行 `inplace` 记为一次 `Write`（若目标文件事先不存在、首次新建则记为 `Create`）；`atomic` 记为临时文件 `Create` + 目标文件 `Rename`（临时文件不残留）。

## 3. 与受控实验的对应关系（预期摘要以 `expected_manifest.json` 为准）

| 实验 / 用例 | 使用样本 | 预期输出摘要 |
| :--- | :--- | :--- |
| 表 1（`TC-CD-4`） | `limit.conf`（100 → 200）、`access_120.log`、`notes.md` | `experiments.table1_double_process_readset`：首批 100 行 / 读完 120 行两段字节摘要、两版 `limit.conf` 摘要、`Fresh` / `Stale` 预期状态 |
| 表 2（`TC-CD-5`） | `limit.conf`（100 → 150 / 200） | `experiments.table2_concurrent_write_conflict`：三种提交次序下的主文件与冲突副本摘要及裁决结果 |
| 表 3（`TC-CD-6`） | `limit.conf` 的 `A`（100）/ `B`（200）字节 | `experiments.table3_crash_injection`：两处强杀恢复后的工作区内容摘要 |
| 5.4 节 100×4KiB（`TC-CD-8`） | `save_blocks/block_050.bin` | `experiments.tc_cd_8_save_100x4k_checkpoint`：`cp-50` 恢复后 4096 字节摘要 |

> 表 3 约定：探针文件使用 `limit.conf`，内容 `A` = 初始 `batch_limit = 100` 版，内容 `B` = 改写为 `batch_limit = 200` 版；若实验脚本选用其它探针文件名，仍应使用与 `A` / `B` 相同的字节串。

## 4. 摘要核对方式

```bash
# 1) 顶层样本文件（含 notes/源码）逐文件 SHA-256
sha256sum fixtures/course_design_samples/*

# 2) 100 个 4 KiB 测试块批量校验
( cd fixtures/course_design_samples/save_blocks && sha256sum -c SHA256SUMS.txt )

# 3) BLAKE3（有 b3sum 时）
( cd fixtures/course_design_samples/save_blocks && b3sum -c BLAKE3SUMS.txt )

# 4) 用仓库自带纯 Python BLAKE3 实现对照 expected_manifest.json
python3 - <<'PY'
import json, hashlib, sys
from pathlib import Path

sys.path.insert(0, "scripts")
from eval_lib import blake3_file

base = Path("fixtures/course_design_samples")
manifest = json.loads((base / "expected_manifest.json").read_text(encoding="utf-8"))
for rel, meta in manifest["fixtures"].items():
    data = (base / rel).read_bytes()
    assert len(data) == meta["bytes"], rel
    assert hashlib.sha256(data).hexdigest() == meta["sha256"], rel
    assert blake3_file(base / rel) == meta["blake3"], rel
print("manifest fixtures OK:", len(manifest["fixtures"]), "files")
PY
```

## 5. 变更纪律

- `expected_manifest.json` 中的 `bytes` / `lines` / `sha256` / `blake3` 均由脚本计算得出，**禁止手工修改**；样本内容如有变更，必须同步重新计算并复核第 4 节全部断言。
- 样本文件不包含任何真实密钥、口令或个人隐私信息；`sample_program.c` / `.rs` 只使用标准库，不依赖第三方包。
- 修改本文件（`notes.md`）后无需更新摘要之外的任何样本，但需重新生成 `expected_manifest.json` 中 `fixtures["notes.md"]` 的字节数与摘要。
