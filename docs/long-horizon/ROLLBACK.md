# OpenScience Long-Horizon Campaign · 关闭、回滚与卸载手册

本文档对应实施计划 PR 8（灰度发布与回滚），用于在发现异常、需要暂停自动调度或完全卸载长程科研控制器时，**零数据丢失、零重复提交**地回退到原有 OpenScience 普通会话流程。

---

## 1. 立即关闭新提交（紧急制动）

长程科研控制器由环境变量 `CAMPAIGN_ENABLED` 控制，**默认关闭（`false`）**。

1. **关闭功能开关**：在控制器运行环境中取消或置零环境变量：
   ```bash
   export CAMPAIGN_ENABLED=0
   ```
   验证开关状态：
   ```bash
   cd services/campaign
   uv run campaign doctor --json
   # 确认输出中 "campaign_enabled": false
   ```
2. **暂停活跃 Campaign**（阻止任何新提案与新领取，保留在途作业对账能力）：
   ```bash
   uv run campaign pause "$CID" --db "$CAMPAIGN_DB" --json
   ```
3. **停止后台 worker 进程**，并确认无残留的 `campaign worker` 进程或第二个提交者：
   ```bash
   pgrep -af "campaign worker" || echo "No active campaign worker"
   ```

---

## 2. 切换 Shadow 模式（只读对账、不提交）

在完全下线前，若集群上仍有已提交的 Slurm 作业在运行，建议以 **Shadow 模式**完成最终状态对账与预算结算，而不触发任何新提交：

```bash
export CAMPAIGN_SHADOW_MODE=1
uv run campaign tick "$CID" --once --shadow --db "$CAMPAIGN_DB" --json
# 或只读对账：
uv run campaign reconcile "$CID" --read-only --db "$CAMPAIGN_DB" --json
```

若存在长期处于 `unknown` 状态的 attempt，在集群侧人工核实（`squeue` / `sacct`）确认无残留作业后，显式关闭并记录理由：

```bash
uv run campaign close-attempt "$CID" \
  --attempt "$ATTEMPT_ID" \
  --reason "Verified via sacct: job never started; closing before rollback" \
  --state cancelled \
  --db "$CAMPAIGN_DB" --json
```

---

## 3. 导出快照与备份数据库（保留远端作业清单与预算账本）

在停止或卸载服务前，务必保留完整业务数据库、远端作业清单与预算记录：

```bash
# 1. 导出结构化 JSON 快照（原子写入，包含 experiments/attempts/actions/reservations/events）
uv run campaign export "$CID" --out "./rollback-export-${CID}.json" --db "$CAMPAIGN_DB" --json

# 2. 备份 SQLite 数据库（建议在 worker 停止后执行）
cp "$CAMPAIGN_DB" "./rollback-backup-$(date -u +%Y%m%dT%H%M%SZ).sqlite"
```

如需向外共享诊断日志，先经过 `campaign.redact.redact_text` / `redact_obj` 脱敏，确保不含路径、密钥与个人标识。

---

## 4. 关闭桌面端入口与卸载服务

1. **关闭桌面端功能开关**：确保桌面端环境变量 `CAMPAIGN_ENABLED` 未设置（或为 `0`），隐藏长程科研页面入口；OpenScience 原有普通 Session、Workspace 与现有 Skill 不受影响。
2. **恢复旧流程前核对唯一提交者**：
   - 确认 `campaign worker` 已停止且 `.worker.lock` 不再被占用；
   - 确认没有残留 cron / systemd / launchd 定时任务调用 `campaign tick` 或 `campaign worker`；
   - 仅在确认无第二个提交者后，再恢复原有手工或 Skill 提交流程。
3. **完全卸载控制器代码（可选）**：
   - 保留第 3 节导出的快照与备份文件至归档目录；
   - 删除 `services/campaign/`（含其独立 `.venv/`）及 `docs/long-horizon/`；
   - `services/campaign/` 不修改 OpenScience 私有应用数据库（`~/Library/...`），卸载后原有 OpenScience 普通 Session 可直接正常使用。
