# 项目规则

- `mise` 是统一命令网关，所有命令通过它调度：高频或本地与 CI 共用的命令写入 `mise.toml`，其余使用 `mise x` 临时执行；变动工具或任务时判断 GitHub Workflow 是否需要更新。
- 执行或新增命令优先使用 `-q`、`--no-progress`、`--fail-fast`、`--json` + `--jq` 等参数，成功零输出或仅留摘要，仅输出警告与错误。
- 查看 `mise.toml` 后通过 `mise run <task>` 执行命令，内部关联的配置文件仅在需要变更时阅读。
