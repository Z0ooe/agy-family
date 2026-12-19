# 家庭组看板维护

本仓库的 main 保留定制。origin 指向个人 Fork，upstream 指向 xy-tuoren/agy-family。请勿使用强制同步或丢弃本地提交。

## 审阅更新

每天北京时间约 09:23 检查上游 main，包含尚未正式发布的提交。可在 Actions → Check upstream 手动运行。有新提交时自动创建或复用一个 PR，在独立只读任务测试 GitHub 生成的临时合并结果。若发生冲突，须先解决冲突再测试。GitHub 可能要求手动允许 PR 的额外 CI 运行。确认 PR 的目标为自己的 main，来源为 xy-tuoren:main。查看 Actions、权限、迁移以及安全入口相关差异，等 CI 通过后使用 Create a merge commit。不会自动批准或合并。长期无活动后请检查计划任务是否仍启用。

## 预演和发布

本机使用 PowerShell 7。沿用原有 D 盘 shield 配置、已登录的 Wrangler 以及本机车主配置。不要上传配置、票据或数据库备份。仅在审查可信代码后运行发布脚本。

```powershell
Set-Location D:\github\agy-family
git switch main
git pull --ff-only origin main
.\maintenance\Publish.ps1
```

默认只打包预演。检查提交和 CI，确认需要发布后再执行下一步。将占位符换成预演打印的完整提交号。先查看迁移列表，确认迁移兼容后才加开关。

```powershell
.\maintenance\Publish.ps1 -ApproveCommit '完整提交号'
.\maintenance\Publish.ps1 -ApproveCommit '完整提交号' -ApplyMigrations
```

脚本会先导出 D1 到本机 shield 目录，执行迁移并部署，再检查健康接口和匿名访问限制。发布后另跑 agy-family open 并复核默认域名、预览入口、限流和成员同步。不要用官方 deploy 或 update --server 覆盖本入口。WAF 由 Cloudflare 域名规则单独管理。

## 回滚

记录发布前的 Worker 版本号。发生异常时先停止后续发布，在 Cloudflare Workers → 对应 Worker → Deployments 中选择此前的版本回滚。回滚 Worker 不会还原 D1。若新旧表结构不兼容，先停止写入，核对导出文件与 D1 恢复点，评估上线后的新增数据后再决定如何恢复，避免直接覆盖。
