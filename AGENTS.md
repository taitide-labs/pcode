# 项目规则

## 命令

- `mise` 是统一命令网关，所有命令通过它调度：高频或本地与 CI 共用的命令写入 `mise.toml`，其余使用 `mise x` 临时执行；变动工具或任务时判断 GitHub Workflow 是否需要更新。
- 执行或新增命令优先使用 `-q`、`--no-progress`、`--fail-fast`、`--json` + `--jq` 等参数，成功零输出或仅留摘要，仅输出警告与错误。
- 查看 `mise.toml` 后通过 `mise run <task>` 执行命令，内部关联的配置文件仅在需要变更时阅读。

## 配置文件

- 添加依赖或初始化配置，必须通过工具内置命令添加，避免手写配置文件，添加的依赖默认使用最新版本。
- 跨端或跨 Crate 共享的依赖版本统一在根 `Cargo.toml` 的 `[workspace.dependencies]` 声明，子 Crate 通过 `.workspace = true` 引用。
- 跨配置共享的项目元信息（如应用名、版本、工具版本）遵循 SSOT，只在单一权威源声明，其余配置与工作流通过变量或工具命令读取。

## 规则与约束

- 设计与防错遵循信任倒金字塔：`Codebase`（类型与 Cargo 依赖边界）→ `Static Analysis`（Clippy / `ast-grep`）→ `Verification`（测试）→ `Prose`（`AGENTS.md` / Skill）。
