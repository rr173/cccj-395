"""运维命令行参考客户端（也可直接照此用 curl 调用 HTTP 接口）。

示例：
  python3 -m emalliance.ctl station-account --url http://127.0.0.1:8101
  python3 -m emalliance.ctl station-experiment --url http://127.0.0.1:8101 \
      --id EXP-001 --minutes 60
  python3 -m emalliance.ctl order-create --operator http://127.0.0.1:8200 \
      --id T-001 --rows S1:S2:100,S2:S3:100
  python3 -m emalliance.ctl order-advance --operator http://127.0.0.1:8200 --id T-001
  python3 -m emalliance.ctl order-cancel  --operator http://127.0.0.1:8200 --id T-002
  python3 -m emalliance.ctl order-get     --operator http://127.0.0.1:8200 --id T-001
  python3 -m emalliance.ctl reconcile-start  --operator http://127.0.0.1:8200 --id R-001
  python3 -m emalliance.ctl reconcile-resume --operator http://127.0.0.1:8200 --id R-001
  python3 -m emalliance.ctl reconcile-get    --operator http://127.0.0.1:8200 --id R-001
"""
from __future__ import annotations

import argparse
import json
import sys
from typing import Any, Dict, List

from .client import OperatorClient, StationClient, TransportError
from .common import ApiError


def _print(obj: Any) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2))


def _parse_rows(text: str) -> List[Dict[str, Any]]:
    rows = []
    for item in text.split(","):
        item = item.strip()
        if not item:
            continue
        parts = item.split(":")
        if len(parts) != 3:
            raise SystemExit(f"行格式应为 转出站:转入站:分钟数，收到：{item!r}")
        src, dst, mins = parts
        try:
            minutes = int(mins)
        except ValueError:
            raise SystemExit(f"分钟数必须是整数：{mins!r}")
        rows.append({"from": src.strip(), "to": dst.strip(), "minutes": minutes})
    if not rows:
        raise SystemExit("至少提供一行，例如 S1:S2:100")
    return rows


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="emalliance.ctl", description="电镜机时联批调拨 CLI")
    sub = p.add_subparsers(dest="cmd", required=True)

    sa = sub.add_parser("station-account")
    sa.add_argument("--url", required=True)

    se = sub.add_parser("station-experiment")
    se.add_argument("--url", required=True)
    se.add_argument("--id", required=True, help="实验编号")
    se.add_argument("--minutes", type=int, required=True)

    so = sub.add_parser("station-order")
    so.add_argument("--url", required=True)
    so.add_argument("--id", required=True, help="调拨单号")

    oc = sub.add_parser("order-create")
    oc.add_argument("--operator", required=True)
    oc.add_argument("--id", required=True, help="调拨单唯一编号")
    oc.add_argument("--rows", required=True, help="形如 S1:S2:100,S2:S3:100")

    og = sub.add_parser("order-get")
    og.add_argument("--operator", required=True)
    og.add_argument("--id", required=True)

    ol = sub.add_parser("order-list")
    ol.add_argument("--operator", required=True)

    oa = sub.add_parser("order-advance")
    oa.add_argument("--operator", required=True)
    oa.add_argument("--id", required=True)

    aa = sub.add_parser("advance-all")
    aa.add_argument("--operator", required=True)

    ox = sub.add_parser("order-cancel")
    ox.add_argument("--operator", required=True)
    ox.add_argument("--id", required=True)

    rs = sub.add_parser("reconcile-start")
    rs.add_argument("--operator", required=True)
    rs.add_argument("--id", required=True, help="对账单唯一编号")
    rs.add_argument("--since", default=None,
                    help="可选起点 JSON，如 {\"S1\":0,\"operator\":0}")

    rr = sub.add_parser("reconcile-resume")
    rr.add_argument("--operator", required=True)
    rr.add_argument("--id", required=True)

    rg = sub.add_parser("reconcile-get")
    rg.add_argument("--operator", required=True)
    rg.add_argument("--id", required=True)

    rl = sub.add_parser("reconcile-list")
    rl.add_argument("--operator", required=True)

    # ---- 电镜预约 / 改签 / 站端核销 ----
    bk = sub.add_parser("booking-create", help="运营端受理预约")
    bk.add_argument("--operator", required=True)
    bk.add_argument("--request-id", required=True, help="预约请求号（重试幂等键）")
    bk.add_argument("--station", required=True, help="站点 id，如 S1")
    bk.add_argument("--start", required=True, help="带时区整分钟，如 2026-12-10T09:00+08:00")
    bk.add_argument("--end", required=True, help="带时区整分钟，如 2026-12-10T10:00+08:00")

    bg = sub.add_parser("booking-get")
    bg.add_argument("--operator", required=True)
    bg.add_argument("--request-id", required=True)

    ba = sub.add_parser("booking-advance")
    ba.add_argument("--operator", required=True)
    ba.add_argument("--request-id", required=True)

    rg = sub.add_parser("reservation-get")
    rg.add_argument("--operator", required=True)
    rg.add_argument("--reservation-id", required=True)

    rl2 = sub.add_parser("reservation-list")
    rl2.add_argument("--operator", required=True)

    rs2 = sub.add_parser("reschedule-create", help="运营端受理跨站改签")
    rs2.add_argument("--operator", required=True)
    rs2.add_argument("--request-id", required=True, help="改签请求号")
    rs2.add_argument("--reservation-id", required=True)
    rs2.add_argument("--confirmation", required=True, help="当前确认凭据")
    rs2.add_argument("--target-station", required=True)
    rs2.add_argument("--start", required=True)
    rs2.add_argument("--end", required=True)

    rsg = sub.add_parser("reschedule-get")
    rsg.add_argument("--operator", required=True)
    rsg.add_argument("--request-id", required=True)

    rsa = sub.add_parser("reschedule-advance")
    rsa.add_argument("--operator", required=True)
    rsa.add_argument("--request-id", required=True)

    rsaall = sub.add_parser("reschedule-advance-all")
    rsaall.add_argument("--operator", required=True)

    sv = sub.add_parser("station-verify", help="站端凭确认凭据+实验编号核销（运营端不可达也可用）")
    sv.add_argument("--url", required=True, help="本站服务 base_url")
    sv.add_argument("--reservation-id", required=True)
    sv.add_argument("--request-id", required=True, help="核销请求号")
    sv.add_argument("--confirmation", required=True)
    sv.add_argument("--experiment-id", required=True)

    sr = sub.add_parser("station-reservation")
    sr.add_argument("--url", required=True)
    sr.add_argument("--reservation-id", required=True)

    srl = sub.add_parser("station-reservations")
    srl.add_argument("--url", required=True)

    args = p.parse_args(argv)

    try:
        if args.cmd == "station-account":
            _print(StationClient("?", args.url).account())
        elif args.cmd == "station-experiment":
            _print(StationClient("?", args.url).register_experiment(args.id, args.minutes))
        elif args.cmd == "station-order":
            _print(StationClient("?", args.url).order_state(args.id))
        elif args.cmd == "order-create":
            status, body = OperatorClient(args.operator).create_order(args.id, _parse_rows(args.rows))
            print(f"HTTP {status}", file=sys.stderr)
            _print(body)
        elif args.cmd == "order-get":
            _print(OperatorClient(args.operator).get_order(args.id))
        elif args.cmd == "order-list":
            _print(OperatorClient(args.operator).list_orders())
        elif args.cmd == "order-advance":
            _print(OperatorClient(args.operator).advance_order(args.id))
        elif args.cmd == "advance-all":
            _print(OperatorClient(args.operator).advance_all())
        elif args.cmd == "order-cancel":
            _print(OperatorClient(args.operator).cancel_order(args.id))
        elif args.cmd == "reconcile-start":
            since = json.loads(args.since) if args.since else None
            _print(OperatorClient(args.operator).reconcile_start(args.id, since))
        elif args.cmd == "reconcile-resume":
            _print(OperatorClient(args.operator).reconcile_resume(args.id))
        elif args.cmd == "reconcile-get":
            _print(OperatorClient(args.operator).reconcile_get(args.id))
        elif args.cmd == "reconcile-list":
            _print(OperatorClient(args.operator).reconcile_list())
        elif args.cmd == "booking-create":
            status, body = OperatorClient(args.operator).booking_create({
                "request_id": args.request_id, "station_id": args.station,
                "start": args.start, "end": args.end})
            print(f"HTTP {status}", file=sys.stderr)
            _print(body)
        elif args.cmd == "booking-get":
            _print(OperatorClient(args.operator).booking_get(args.request_id))
        elif args.cmd == "booking-advance":
            _print(OperatorClient(args.operator).booking_advance(args.request_id))
        elif args.cmd == "reservation-get":
            _print(OperatorClient(args.operator).reservation_get(args.reservation_id))
        elif args.cmd == "reservation-list":
            _print(OperatorClient(args.operator).reservation_list())
        elif args.cmd == "reschedule-create":
            status, body = OperatorClient(args.operator).reschedule_create({
                "request_id": args.request_id,
                "reservation_id": args.reservation_id,
                "confirmation": args.confirmation,
                "target_station": args.target_station,
                "start": args.start, "end": args.end})
            print(f"HTTP {status}", file=sys.stderr)
            _print(body)
        elif args.cmd == "reschedule-get":
            _print(OperatorClient(args.operator).reschedule_get(args.request_id))
        elif args.cmd == "reschedule-advance":
            _print(OperatorClient(args.operator).reschedule_advance(args.request_id))
        elif args.cmd == "reschedule-advance-all":
            _print(OperatorClient(args.operator).reschedule_advance_all())
        elif args.cmd == "station-verify":
            status, body = StationClient("?", args.url).reservation_verify(
                args.reservation_id,
                {"request_id": args.request_id, "confirmation": args.confirmation,
                 "experiment_id": args.experiment_id})
            print(f"HTTP {status}", file=sys.stderr)
            _print(body)
        elif args.cmd == "station-reservation":
            _print(StationClient("?", args.url).reservation_state(args.reservation_id))
        elif args.cmd == "station-reservations":
            _print(StationClient("?", args.url).list_reservations())
        return 0
    except ApiError as e:
        _print(e.to_body())
        print(f"ERROR {e.status} {e.code}: {e.message}", file=sys.stderr)
        return 2
    except TransportError as e:
        print(f"TRANSPORT_UNCERTAIN: {e}", file=sys.stderr)
        return 3


if __name__ == "__main__":
    raise SystemExit(main())
