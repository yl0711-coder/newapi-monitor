# 贡献指南

欢迎提 Issue 和 Pull Request。

## 文档入口

- 开发实施、自检、测试与临时文件管理：[开发守则](docs/开发守则.md)。
- 独立 Review：[review守则](docs/review守则.md)。

下列命令是按改动选择的开发工具入口。

## 本地开发

```bash
go test ./...    # 单元测试
go vet ./...     # 静态检查
node --test dev/tests/*.test.mjs # Node 22+，执行真实前端渲染函数的离线状态测试
gofmt -l .       # 检查格式(应无输出)
go build .       # 构建二进制
# Linux / CI：使用与目标构建相同的 Go 1.26.10、GOOS/GOARCH/CGO 配置。
SOURCE_MANIFEST_SHA256=$(CGO_ENABLED=0 GOOS=linux go run ./cmd/buildmanifest)
docker build --build-arg SOURCE_MANIFEST_SHA256="$SOURCE_MANIFEST_SHA256" \
  --build-arg VCS_REF="$(git rev-parse HEAD)" --build-arg IMAGE_VERSION=<已批准的版本> -t newapi-monitor:<已批准的版本> .
```

## 提交 PR

镜像构建或本机 8204 切换仍需用户明确授权。未提交源码的 revision 必须带 `-dirty`；
源码清单区分 CRLF 原始输入和 LF 副本，必须对实际构建上下文生成，不能复用旧标签。
运行基底必须没有旧 `/app/monitor` 程序；构建后核对 `/app/buildinfo/`、镜像标签、
二进制 SHA256 和工具链，记录实际镜像大小及文件系统层数。

- 代码保持 `gofmt` 格式化(`gofmt -w .`);
- 新功能 / 修复请尽量附带测试;
- PR 会自动跑 CI(vet、lint、前端测试、全量 race 测试),通过后再合并;
- 写测试、调整 CI 前先读 [`docs/CI-规范.md`](docs/CI-规范.md)(测试耗时规则、race 分配、耗时表刷新、偶发失败处理)。

## 约定

- 开发与维护必须遵守 [开发守则](docs/开发守则.md)。其中第 1.4、1.5 节明确：用户当前负责异常监控、模型统计、客户排障、客户维护、问题预警五个模块；相关开发不得影响其他功能正常使用，必须验证共享改动的影响；每轮开发交付前清理本任务产生的临时文件，并保留正式验收证据及其他会话已有文件。
- 测试、构建、浏览器 profile 和缓存优先写入 D 盘；运行前显式配置临时目录，用完立即清理。必须留存的证据先归档并校验；不依赖 C 盘默认缓存，不擅自迁移或删除 Docker/WSL 运行磁盘。
- 8204 镜像和版本恢复备份各只保留最近四个版本，每次成功重建并完成观察后删除超出的旧版本及同版本重复备份；该清理已有用户持续授权，重建与切换仍须单独授权。镜像用 `node dev/cleanup-8204-images.mjs` 预览，再加 `--apply --out <证据JSON路径>` 执行。备份按实际源版本各保留最新一套完整备份，先核对保留项的 manifest、字节数和 SHA-256，再定点删除旧备份，详见开发守则第 4.1 节。保护容器引用、其他服务标签、运行数据及数据卷，同时清理本轮临时文件及可回收构建缓存。
- 镜像由 CI 在 `main` 推送 / 打 `v*` tag 时自动构建并发布到 GHCR;
- **不要提交任何密钥 / `.env` / 数据库文件**(见 `.gitignore`)。
