"""高校电镜机时联批调拨系统（仅依赖 Python 标准库）。

模块划分：
- common          领域校验、净差计算、状态常量、错误类型
- client          HTTP 客户端（把链路异常统一为 TransportError）
- station_store   站端 SQLite 台账（实验登记 + 调拨承诺/收回/结算/入账）
- station_server  站端 HTTP 服务（每站独立进程、独立数据库）
- operator_store  运营员 SQLite 订单库
- operator_engine 整单状态机与两阶段承诺/补偿编排
- operator_server 运营员 HTTP 服务
- reconciliation  联盟对账（按编号发起/续办/查询，因果核对与恒等式）
- ctl             命令行参考客户端
"""

__version__ = "1.1.0"
