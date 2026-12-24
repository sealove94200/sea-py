# Scaleway Python 版部署

Scaleway 容器只能跑镜像，不能直接上传 main.py。流程：

1. 把本目录（Dockerfile + main.py）推到一个 GitHub 仓库，用 GitHub Actions 构建镜像并推到 GHCR，得到类似 ghcr.io/<账号>/<仓库>:latest 的镜像地址。仓库要公开，或者把 GHCR 包设为公开，Scaleway 才能拉。
2. Scaleway 控制台打开现有容器 container-blissful-sammet，Settings 里把镜像地址换成新镜像，端口保持 3000，70mvCPU/150MB 不动，重新部署。
3. 环境变量不用改：main.py 已兼容现有变量名 ARGO_DOMAIN / ARGO_AUTH / TUNNEL_TRANSPORT_PROTOCOL，BOT_TOKEN / CHAT_ID / UUID 同名。
4. Cloudflare 固定隧道 way.seaa.ccwu.cc 的服务地址要从 http://localhost:8001 改成 http://localhost:3000（Python 版直接监听 3000，没有 Xray 的 8001）。
5. 部署后看日志：[app] ready 3000、[app] edge protocol http2、[app] edge ok，TG 推新链接后测速。

回滚：镜像地址改回 ghcr.io/sealove94200/sea:love，隧道服务地址改回 http://localhost:8001，重新部署。原配置备份见 scaleway-backup-20261225.md。
