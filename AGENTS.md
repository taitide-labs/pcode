# 项目规则

## 命令

- `mise` 是统一命令网关：查看 `mise.toml` 任务后直接通过 `mise run <task>` 整体调用并按需透传参数，避免拆解手动执行其内部子命令；关联配置文件仅在需要变更时阅读。
- 一次性命令通过 `mise x` 执行，高频或本地与 GitHub Actions 共用的命令写入 `mise.toml`；变动工具或任务时同步评估 GitHub Actions 是否需要更新。
- 本地执行或新增命令优先使用 `-q`、`--no-progress`、`--fail-fast`、`--json` + `--jq` 等参数，成功零输出或仅留摘要，仅输出警告与错误；GitHub Actions 中按阶段拆分 step 并保留编译与测试耗时摘要，仅静音环境准备与进度条。

## 配置文件

- 添加依赖或初始化配置，必须通过工具内置命令添加，避免手写配置文件，添加的依赖默认使用最新版本。
- 跨端或跨 Crate 共享的依赖版本统一在根 `Cargo.toml` 的 `[workspace.dependencies]` 声明，子 Crate 通过 `.workspace = true` 引用。
- 跨配置共享的项目元信息（如应用名、版本、工具版本）遵循 SSOT，只在单一权威源声明，其余配置与工作流通过变量或工具命令读取。

## 规则与约束

- 设计、修复缺陷或新增约束时遵循信任倒金字塔，见 [docs/rules/development-standards.md](docs/rules/development-standards.md)。
