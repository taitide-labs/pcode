# Changelog

## 0.1.0 (2026-12-27)


### ⚠ BREAKING CHANGES

* **kernel:** 加固持久内核安全与物理性能并交付 2026 生产级行走骨架 ([#28](https://github.com/taitide-labs/pcode/issues/28))
* **kernel:** 加固 ParkTicket 单次消费并收敛审查收尾项 ([#26](https://github.com/taitide-labs/pcode/issues/26))
* **kernel:** 重构强类型契约、SQLite 存储与流式执行热路径 ([#24](https://github.com/taitide-labs/pcode/issues/24))
* **kernel:** 重构持久内核提交线、统一有界调度核与增量编排层 ([#23](https://github.com/taitide-labs/pcode/issues/23))
* **harness:** 完备核心协议、并发调度底座与编排规范 ([#22](https://github.com/taitide-labs/pcode/issues/22))
* **architecture:** 抽离持久平台引擎并重构 Harness 架构与全链路防线 ([#18](https://github.com/taitide-labs/pcode/issues/18))
* **harness:** 建立持久代理编排内核与全链路验证体系 ([#13](https://github.com/taitide-labs/pcode/issues/13))

### Features

* **app:** 接入 NSH 应用骨架与签名自动更新 ([#8](https://github.com/taitide-labs/pcode/issues/8)) ([@superxxl](https://github.com/superxxl)) ([2c898d0](https://github.com/taitide-labs/pcode/commit/2c898d05c3bf4be56d1af7a06b6314de5bbd6f12))
* **harness:** 完备核心协议、并发调度底座与编排规范 ([#22](https://github.com/taitide-labs/pcode/issues/22)) ([@superxxl](https://github.com/superxxl)) ([3963d67](https://github.com/taitide-labs/pcode/commit/3963d672d0b449afd8a5a847f7badb35bbc047ea))
* **harness:** 建立持久代理编排内核与全链路验证体系 ([#13](https://github.com/taitide-labs/pcode/issues/13)) ([@superxxl](https://github.com/superxxl)) ([416426f](https://github.com/taitide-labs/pcode/commit/416426f7185c5c4451c2e1626c3eb40a28e33889))
* **kernel:** 加固持久内核安全与物理性能并交付 2026 生产级行走骨架 ([#28](https://github.com/taitide-labs/pcode/issues/28)) ([@superxxl](https://github.com/superxxl)) ([0d92785](https://github.com/taitide-labs/pcode/commit/0d927859e4357ccb2c4a5cc70d94b26eb7eb0c20))


### Bug Fixes

* **ci:** 修复 nightly 变异测试分片与工具安装 ([#14](https://github.com/taitide-labs/pcode/issues/14)) ([@superxxl](https://github.com/superxxl)) ([bb20189](https://github.com/taitide-labs/pcode/commit/bb20189ea8460b748626facde1b239a018c50c13))
* **ci:** 修复 SimClock Kani 证明并接入路径过滤 PR 验证与变异去噪 ([#19](https://github.com/taitide-labs/pcode/issues/19)) ([@superxxl](https://github.com/superxxl)) ([67abe15](https://github.com/taitide-labs/pcode/commit/67abe1504538a32962b15c98ab4bad42bb49e194))
* **ci:** 扩容 nightly 变异测试分片并开启增量编译 ([#16](https://github.com/taitide-labs/pcode/issues/16)) ([@superxxl](https://github.com/superxxl)) ([36aed98](https://github.com/taitide-labs/pcode/commit/36aed981b71627a43b5db40f5413c4e532c8ab20))
* **ci:** 提前创建 mutants 输出父目录 ([#15](https://github.com/taitide-labs/pcode/issues/15)) ([@superxxl](https://github.com/superxxl)) ([0e860ae](https://github.com/taitide-labs/pcode/commit/0e860aef75252143ca7d8d02d79d0e7e2f895e84))
* **ci:** 移除易腐 Kani 缓存、还原 warmup 并统一从 mise 读取版本 ([#20](https://github.com/taitide-labs/pcode/issues/20)) ([@superxxl](https://github.com/superxxl)) ([ce96083](https://github.com/taitide-labs/pcode/commit/ce9608322284defbd502aadc2030b4807409dfdb))
* **kernel:** 修复变异审计暴露的缺陷并优化测试与编译流水线 ([#27](https://github.com/taitide-labs/pcode/issues/27)) ([@superxxl](https://github.com/superxxl)) ([a28d584](https://github.com/taitide-labs/pcode/commit/a28d584647b22df46d4a168f430618b038e84164))
* **kernel:** 修复存储故障事件时序、流式首字延迟与变异测试跨包范围 ([#29](https://github.com/taitide-labs/pcode/issues/29)) ([@superxxl](https://github.com/superxxl)) ([363bed4](https://github.com/taitide-labs/pcode/commit/363bed42b3bf62baed1ac10801e050aa62c8f648))
* **kernel:** 加固 ParkTicket 单次消费并收敛审查收尾项 ([#26](https://github.com/taitide-labs/pcode/issues/26)) ([@superxxl](https://github.com/superxxl)) ([b475c43](https://github.com/taitide-labs/pcode/commit/b475c43ec58ef2e3c6892edb90f0c61d96247643))


### Performance Improvements

* **ci:** 精简 Kani 无效缓存、并行化 Mutants 安装并新增体检汇总报告 ([#21](https://github.com/taitide-labs/pcode/issues/21)) ([@superxxl](https://github.com/superxxl)) ([2ba89a2](https://github.com/taitide-labs/pcode/commit/2ba89a2fb0f67c94f9993e35a5a36f93191224bc))


### Code Refactoring

* **architecture:** 抽离持久平台引擎并重构 Harness 架构与全链路防线 ([#18](https://github.com/taitide-labs/pcode/issues/18)) ([@superxxl](https://github.com/superxxl)) ([03533cf](https://github.com/taitide-labs/pcode/commit/03533cfba22eadbd8528c505afc170065cebdd71))
* **kernel:** 重构强类型契约、SQLite 存储与流式执行热路径 ([#24](https://github.com/taitide-labs/pcode/issues/24)) ([@superxxl](https://github.com/superxxl)) ([126bdef](https://github.com/taitide-labs/pcode/commit/126bdefea640bc42672c878437c0830e1782b509))
* **kernel:** 重构持久内核提交线、统一有界调度核与增量编排层 ([#23](https://github.com/taitide-labs/pcode/issues/23)) ([@superxxl](https://github.com/superxxl)) ([aed4870](https://github.com/taitide-labs/pcode/commit/aed4870540328f75415a68996e46391a16d51a72))
