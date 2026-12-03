# yangyang-cold-chain-facet-cutover

冷链招标分面索引与版本切换。服务接收冷链货运招标温区筛选字段相关操作，输出可回滚的温区查询发布凭证。业务规则、数据对象及变化见 [业务说明](DOMAIN.md)。

## 本地运行

```sh
python3 --version
python3 -m unittest
python3 -m service actions
python3 -m service --db state/demo.sqlite3 demo
python3 -m service --db state/demo.sqlite3 audit
python3 -m service --db state/demo.sqlite3 serve
```

使用 Python 3.11.2。CLI、HTTP 服务和测试仅依赖标准库。已有 pytest 的环境可直接执行 `pytest -q`。

## 同车分段配载

除温区分面切换外，服务内置按**原温区搜货**的同车分段配载链路（`service/domain/stowage.py`）：登记车辆有序路段容量与货单区间，`recommend-stowage` 精确推荐能一起装下的最多货单，同数按原搜索名次取舍；晚到的 `record-capacity-reduction` 只改对应路段并失效覆盖该段的旧推荐；已确认装车照运并占位，未装货重新成组推荐；确认与减容按账本入账序号定先后，旧证失效后拒绝装车（`409 recommendation_invalid`）；签证重试不重复占位，`loading-certificate` 回读可查当时推荐的配载依据。

```sh
python3 -m service --db state/stowage-demo.sqlite3 demo --scenario fixtures/stowage-demo.json
python3 -m pytest tests/test_stowage.py -q
```

动作与字段契约见 [分段配载说明](docs/STOWAGE.md)。

## 容器

```sh
docker compose up -d --build --wait
docker compose exec api python3 -m service demo
docker compose exec api python3 -m service audit
docker compose down
```

Compose 默认绑定本机端口 19501，命名卷保留数据库。查看 [HTTP 接口](docs/API.md)、[运维说明](docs/OPERATIONS.md)与[业务演示](docs/SCENARIO.md)。
