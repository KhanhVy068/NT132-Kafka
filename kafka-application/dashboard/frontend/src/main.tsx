import React, { useState as state, useEffect as effect } from "react";
import { createRoot } from "react-dom/client";
import {
  LayoutGrid,
  Database,
  Zap,
  Network,
  History,
  Share2,
  RefreshCw,
  Plus,
  Play,
  Square,
  Box,
  Radio,
  Activity,
  Layers,
  BookOpen,
  Search,
  ArrowRight,
  Trash2,
  Pencil,
  RotateCcw,
  X,
} from "lucide-react";
import {
  AreaChart,
  Area,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
  CartesianGrid,
} from "recharts";
import "./style.css";
const pages = [
  "Tổng quan",
  "Đồng bộ CDC",
  "Flash Sale",
  "Consumer Rebalancing",
  "Event Replay",
  "Phân phối thanh toán",
];
const icons = [LayoutGrid, Database, Zap, Network, History, Share2];
const fmt = (v: any) =>
  v && typeof v === "object"
    ? JSON.stringify(v)
    : v == null
      ? "—"
      : typeof v === "number"
        ? v.toLocaleString("vi-VN")
        : String(v);
const when = (t: any) =>
  t
    ? new Date(t).toLocaleString("vi-VN", { timeZone: "Asia/Ho_Chi_Minh" })
    : "—";
const arr = (d: any) => (Array.isArray(d) ? d : []);
const enc = encodeURIComponent;
async function api(path: string, method = "GET", body?: any) {
  const form = body instanceof FormData;
  const r = await fetch("/api/v1/" + path, {
    method,
    headers: body && !form ? { "Content-Type": "application/json" } : {},
    body: form ? body : JSON.stringify(body),
  });
  const d = await r.json().catch(() => null);
  if (!r.ok)
    throw Error(
      r.status +
        " · " +
        (typeof d?.detail === "string"
          ? d.detail
          : JSON.stringify(d?.detail || r.statusText)),
    );
  return d;
}
const post = (p: string, d?: any) => api(p, "POST", d);
function useData(path: string, ms = 0) {
  const [d, set] = state<any>(null),
    [e, err] = state(""),
    [n, inc] = state(0);
  effect(() => {
    set(null);
    err("");
  }, [path]);
  effect(() => {
    let off = false,
      t: any;
    async function read() {
      try {
        const v = await api(path);
        if (!off) {
          set(v);
          err("");
        }
      } catch (x) {
        if (!off) err(String(x));
      } finally {
        if (!off && ms) t = setTimeout(read, ms);
      }
    }
    if (path) read();
    return () => {
      off = true;
      clearTimeout(t);
    };
  }, [path, n, ms]);
  return { d, e, reload: () => inc((x) => x + 1) };
}
function live(path: string) {
  const [d, set] = state<any>(null);
  effect(() => {
    set(null);
    if (!path) return;
    let off = false,
      w: WebSocket,
      t: any;
    function connect() {
      w = new WebSocket(
        (location.protocol === "https:" ? "wss://" : "ws://") +
          location.host +
          "/ws/" +
          path,
      );
      w.onmessage = (m) => {
        if (!off) set(JSON.parse(m.data).data ?? null);
      };
      w.onclose = () => {
        if (!off) {
          set(null);
          t = setTimeout(connect, 4000);
        }
      };
    }
    connect();
    return () => {
      off = true;
      clearTimeout(t);
      w.close();
    };
  }, [path]);
  return d;
}
function job() {
  const [busy, set] = state(false),
    [error, err] = state("");
  return {
    busy,
    error,
    run: async (fn: () => Promise<any>) => {
      if (busy) return;
      set(true);
      err("");
      try {
        await fn();
      } catch (x) {
        err(String(x));
      } finally {
        set(false);
      }
    },
  };
}
function Alert({ v }: { v: any }) {
  return v ? <p className="alert">{String(v)}</p> : null;
}
function Badge({ v }: { v: any }) {
  return (
    <span
      className={
        "tag " +
        (/^(ok|stable|running|active|success|completed|done|ready|synced|assigned|true)$/i.test(
          v,
        )
          ? "good"
          : /error|failed|faulty|failure|rejected|false/i.test(v)
            ? "bad"
            : "")
      }
    >
      {fmt(v)}
    </span>
  );
}
function Raw({ d }: { d: any }) {
  return d != null ? (
    <details>
      <summary>Dữ liệu API</summary>
      <pre>{JSON.stringify(d, null, 2)}</pre>
    </details>
  ) : null;
}
function Grid({ rows }: { rows: any[][] }) {
  return (
    <div className="stats">
      {rows.map(([l, v, Icon]) => (
        <section key={l}>
          <div className="tile">
            <Icon size={21} />
          </div>
          <div>
            <small>{l}</small>
            <strong>{fmt(v)}</strong>
          </div>
        </section>
      ))}
    </div>
  );
}
function Table({ cols, rows }: { cols: string[]; rows: any[][] }) {
  return (
    <div className="scroll">
      <table>
        <thead>
          <tr>
            {cols.map((c) => (
              <th key={c}>{c}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((r, i) => (
            <tr key={i}>
              {r.map((v, j) => (
                <td key={j}>{React.isValidElement(v) ? v : fmt(v)}</td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
      {!rows.length && <p className="empty">Chưa có dữ liệu</p>}
    </div>
  );
}
function Services({ only = false }: { only?: boolean }) {
  const s = live("services"),
    r = useData(s ? "" : "services", 8000),
    j = job();
  const rows = arr(s || r.d).filter(
    (x) => !only || /^(inventory-\d+|notification-1|payment-1)$/.test(x.name),
  );
  const active = rows.filter((x) => x.state === "running").length;
  return (
    <>
      <section>
        <header>
          <h2>{only ? "Điều khiển dịch vụ" : "Trạng thái dịch vụ"}</h2>
          <Badge v={s ? "LIVE · " + active + "/" + rows.length : "REST"} />
        </header>
        <Alert v={r.e || j.error} />
        <Table
          cols={["Dịch vụ", "Trạng thái", "Thao tác"]}
          rows={rows.map((x) => {
            let on = x.state === "running",
              allowed =
                /^(inventory-[123]|(payment|notification|stock-view|cdc-adapter|connect|broker|inventory-postgres|stock-view-postgres)-1)$/.test(
                  x.name,
                );
            return [
              <b title={x.status}>{x.remote ? "Kafka · VM từ xa" : x.name}</b>,
              <Badge v={x.state} />,
              x.remote ? <button disabled title={x.status}>Chỉ giám sát</button> : allowed ? (
                <button
                  disabled={j.busy}
                  onClick={() => {
                    if (!on || confirm("Dừng " + x.name + " trong môi trường đang chọn?"))
                      j.run(async () => {
                        await post(
                          "services/" + x.name + "/" + (on ? "stop" : "start"),
                        );
                        r.reload();
                      });
                  }}
                >
                  {on ? <Square /> : <Play />}
                  {on ? "Dừng" : "Bật"}
                </button>
              ) : (
                "Tác vụ nền"
              ),
            ];
          })}
        />
      </section>
    </>
  );
}
function productOptions(ps: any[], skip: string[] = []) {
  return (
    <>
      <option value="">Chọn sản phẩm</option>
      {ps
        .filter((p) => p.is_active && !skip.includes(p.product_id))
        .map((p) => (
          <option key={p.product_id} value={p.product_id}>
            {p.product_id} · {p.product_name} ({p.stock})
          </option>
        ))}
    </>
  );
}
function Overview() {
  const p = useData("products?active_only=false"),
    all = arr(p.d),
    j = job();
  const [q, Q] = state(""),
    [edit, E] = state<any>(null),
    [stock, S] = state(false),
    [allTests, T] = state(false);
  const ps = all.filter(
    (x) =>
      (allTests ||
        !/^(FS-TEST|RP-TEST|RB-TEST|E2E-|UC05-)/i.test(x.product_id)) &&
      (x.product_id + " " + x.product_name)
        .toLowerCase()
        .includes(q.toLowerCase()),
  );
  const active = ps.filter((x) => x.is_active);
  function save(ev) {
    ev.preventDefault();
    const f = new FormData(ev.currentTarget);
    j.run(async () => {
      const pid = String(f.get("id")).trim(),
        path = "products/" + enc(pid);
      if (stock)
        await api(path + "/stock", "PUT", {
          expected_version: edit.version,
          stock: Number(f.get("stock")),
        });
      else {
        let image_url = edit.image_url ?? null,
          file = f.get("file") as File;
        if (file?.size) {
          const a = new FormData();
          a.append("file", file);
          image_url = (await post("images", a)).image_url;
        }
        const meta = { product_name: f.get("title"), image_url };
        if (edit.product_id)
          await api(path, "PATCH", {
            ...meta,
            expected_updated_at: edit.updated_at,
          });
        else
          await post("products", {
            ...meta,
            product_id: pid,
            stock: Number(f.get("stock")),
          });
      }
      E(null);
      p.reload();
    });
  }
  return (
    <>
      <Grid
        rows={[
          ["Sản phẩm đang bán", p.d ? active.length : null, Box],
          [
            "Tổng tồn theo bộ lọc",
            p.d ? active.reduce((a, x) => a + x.stock, 0) : null,
            Layers,
          ],
          [
            "Đã hết hàng",
            p.d ? active.filter((x) => !x.stock).length : null,
            Activity,
          ],
        ]}
      />
      <div className="split">
        <section>
          <header>
            <h2>Quản lý sản phẩm</h2>
            <button
              className="primary"
              onClick={() => {
                S(false);
                E({});
              }}
            >
              <Plus />
              Thêm mới
            </button>
          </header>
          <div className="row">
            <Search size={18} />
            <input
              placeholder="Tìm theo tên, mã sản phẩm"
              value={q}
              onChange={(e) => Q(e.target.value)}
            />
            <label className="row">
              <input
                type="checkbox"
                checked={allTests}
                onChange={(e) => T(e.target.checked)}
              />
              Cả mã test
            </label>
            <button title="Đọc lại" onClick={p.reload}>
              <RefreshCw />
            </button>
          </div>
          <Alert v={p.e || j.error} />
          <Table
            cols={["Sản phẩm", "Tồn kho", "Thao tác"]}
            rows={ps.map((x) => [
              <div className="row">
                {x.image_url?.startsWith("/images/") ? (
                  <img src={x.image_url} />
                ) : (
                  <div className="tile">
                    <Box size={18} />
                  </div>
                )}
                <div>
                  <b>{x.product_name}</b>
                  <small>
                    {x.product_id}
                    {x.is_active ? "" : " · Đã ẩn"}
                  </small>
                </div>
              </div>,
              <button
                title="Sửa tồn"
                onClick={() => {
                  S(true);
                  E(x);
                }}
              >
                {x.stock}
              </button>,
              <div className="row">
                <button
                  title="Sửa tên và ảnh"
                  onClick={() => {
                    S(false);
                    E(x);
                  }}
                >
                  <Pencil />
                </button>
                <button
                  title={x.is_active ? "Ẩn" : "Khôi phục"}
                  disabled={j.busy}
                  onClick={() => {
                    if (
                      confirm(
                        (x.is_active ? "Ẩn " : "Khôi phục ") +
                          x.product_id +
                          "?",
                      )
                    )
                      j.run(async () => {
                        await api(
                          "products/" +
                            enc(x.product_id) +
                            (x.is_active ? "" : "/restore"),
                          x.is_active ? "DELETE" : "POST",
                        );
                        p.reload();
                      });
                  }}
                >
                  {x.is_active ? <Trash2 /> : <RotateCcw />}
                </button>
              </div>,
            ])}
          />
        </section>
        <Services />
      </div>
      {edit && (
        <div className="overlay">
          <section>
            <header>
              <h2>
                {stock
                  ? "Điều chỉnh tồn kho"
                  : edit.product_id
                    ? "Sửa sản phẩm"
                    : "Sản phẩm mới"}
              </h2>
              <button onClick={() => E(null)}>
                <X />
              </button>
            </header>
            <form onSubmit={save}>
              <label>
                Mã sản phẩm
                <input
                  name="id"
                  required
                  readOnly={!!edit.product_id}
                  defaultValue={edit.product_id}
                  pattern="[A-Za-z0-9_\-]{1,50}"
                />
              </label>
              {!stock && (
                <>
                  <label>
                    Tên sản phẩm
                    <input
                      name="title"
                      required
                      defaultValue={edit.product_name}
                    />
                  </label>
                  <label>
                    Ảnh · JPG, PNG, WebP
                    <input
                      type="file"
                      name="file"
                      accept="image/jpeg,image/png,image/webp"
                    />
                  </label>
                </>
              )}
              {(stock || !edit.product_id) && (
                <label>
                  Tồn kho
                  <input
                    name="stock"
                    type="number"
                    required
                    min="0"
                    defaultValue={edit.stock ?? 100}
                  />
                </label>
              )}
              <Alert v={j.error} />
              <button disabled={j.busy} className="primary">
                Lưu thay đổi
              </button>
            </form>
          </section>
        </div>
      )}
    </>
  );
}
function saved(k: string, restore = true): [string, (v: string) => void] {
  const [v, set] = state(restore ? localStorage.getItem(k) || "" : "");
  return [
    v,
    (x) => {
      localStorage.setItem(k, x);
      set(x);
    },
  ];
}
function Sale() {
  const [id, I] = saved("fs"),
    [points, add] = state<any[]>([]),
    j = job(),
    ps = useData("products"),
    h = useData("sales");
  const feed = live(id ? "sales?run_id=" + enc(id) : ""),
    f = feed?.run_id === id && feed?.status !== "UNKNOWN" ? feed : null;
  const q = useData(id && !f ? "sales/" + enc(id) : "", 5000),
    d = f || q.d || {},
    finished = ["COMPLETED", "FAILED", "STOPPED"].includes(d.status);
  const r = useData(finished && id ? "sales/" + enc(id) + "/result" : "");
  effect(() => {
    add([]);
  }, [id]);
  effect(() => {
    if (d.sampled_at)
      add((a) =>
        [...a.filter((x) => x.sampled_at !== d.sampled_at), d].slice(-600),
      );
    if (finished) h.reload();
  }, [d.sampled_at, d.status]);
  const inv = d.inventory || {},
    data = arr(r.d?.snapshots).length ? r.d.snapshots : points;
  function start(e) {
    e.preventDefault();
    const a = new FormData(e.currentTarget);
    j.run(async () => {
      const res = await post("sales", {
        product_id: a.get("pid"),
        count: Number(a.get("count")),
        quantity: Number(a.get("qty")),
        rate: Number(a.get("rate")),
      });
      I(res.run_id);
      h.reload();
    });
  }
  return (
    <>
      <div className="split">
        <section>
          <header>
            <h2>Phát đơn hàng</h2>
            <Zap size={19} />
          </header>
          <form onSubmit={start}>
            <label>
              Sản phẩm
              <select required name="pid">
                {productOptions(arr(ps.d))}
              </select>
            </label>
            <div className="row">
              {[
                ["count", "Số đơn", 50, 10000],
                ["qty", "SL / đơn", 1, 1000],
                ["rate", "Đơn / giây", 2, 1000],
              ].map(([k, l, n, m]) => (
                <label key={k}>
                  {l}
                  <input
                    name={String(k)}
                    required
                    type="number"
                    min={1}
                    max={m}
                    defaultValue={n}
                  />
                </label>
              ))}
            </div>
            <div className="row">
              <button
                className="primary"
                disabled={
                  j.busy ||
                  ["RUNNING", "STARTING", "DRAINING", "STOPPING"].includes(
                    d.status,
                  )
                }
              >
                <Play />
                Phát đơn
              </button>
              <button
                type="button"
                disabled={j.busy || !["PENDING", "RUNNING"].includes(d.status)}
                onClick={() => j.run(() => post("sales/" + id + "/stop"))}
              >
                <Square />
                Dừng phát
              </button>
            </div>
          </form>
          <Alert v={j.error || ps.e || q.e || r.e || d.error} />
        </section>
        <section>
          <header>
            <h2>{id || "Chưa chọn phiên"}</h2>
            <Badge v={d.status} />
          </header>
          <div className="row">
            {[
              ["Đã phát", d.sent],
              ["Đã xử lý", d.processed],
              ["Đang chờ", d.pending_orders],
              ["Lag", d.consumer_lag],
            ].map(([k, v]) => (
              <label key={k}>
                {k}
                <strong>{fmt(v)}</strong>
              </label>
            ))}
          </div>
          <progress max={100} value={d.producer_progress || 0} />
          <small>
            Tiến độ phát {fmt(d.producer_progress)}% · Lag cao nhất{" "}
            {fmt(d.peak_lag)}
          </small>
          <p>
            Giữ thành công <b>{fmt(inv.ever_reserved)}</b> · Từ chối{" "}
            <b>{fmt(inv.rejected)}</b> · Hoàn <b>{fmt(inv.released)}</b> · Tồn{" "}
            <b>{fmt(inv.current_stock)}</b>
          </p>
        </section>
      </div>
      <div className="split">
        <section>
          <header>
            <h2>Consumer lag theo giây</h2>
            <Badge v={f ? "WebSocket" : "REST"} />
          </header>
          {data.length ? (
            <ResponsiveContainer width="100%" height={210}>
              <AreaChart data={data}>
                <CartesianGrid stroke="#e6e9ec" vertical={false} />
                <XAxis
                  dataKey="elapsed_seconds"
                  tickFormatter={(n) => Number(n).toFixed(1)}
                  minTickGap={22}
                />
                <YAxis width={42} />
                <Tooltip />
                <Area
                  type="linear"
                  name="Lag"
                  dataKey="consumer_lag"
                  strokeWidth={2}
                  stroke="#ec6535"
                  fill="#ffdfce"
                  isAnimationActive={false}
                />
              </AreaChart>
            </ResponsiveContainer>
          ) : (
            <p className="empty">Chờ dữ liệu từ phiên Flash Sale</p>
          )}
        </section>
        <section>
          <h2>Partition · orders.created</h2>
          <Table
            cols={["Partition", "Đã phát", "Lag"]}
            rows={arr(d.partitions).map((x) => [
              "P" + x.partition,
              x.sent,
              x.lag,
            ])}
          />
        </section>
      </div>
      <section>
        <header>
          <h2>Lịch sử phiên</h2>
          <button onClick={h.reload}>
            <RefreshCw /> Cập nhật
          </button>
        </header>
        <Alert v={h.e} />
        <Table
          cols={["Mã phiên", "Sản phẩm", "Đã phát", "Xử lý", "Trạng thái"]}
          rows={arr(h.d).map((x) => [
            <button onClick={() => I(x.run_id)}>{x.run_id}</button>,
            x.product_id,
            x.sent,
            x.processed,
            <Badge v={x.status} />,
          ])}
        />
      </section>
    </>
  );
}
function Rebalance() {
  const w = live("rebalance"),
    r = useData(!w ? "rebalance/status" : ""),
    h = useData("rebalance/history", 15000),
    j = job(),
    d = w || r.d || {};
  const [topic, T] = state("orders.created");
  function cmd(x: string) {
    j.run(async () => {
      await post("rebalance/" + x);
      r.reload();
      h.reload();
    });
  }
  return (
    <>
      <section>
        <header>
          <h2>inventory-group</h2>
          <Badge v={d.group_state} />
          <div className="row">
            <button disabled={j.busy} onClick={() => cmd("scale/2")}>
              <Plus />
              Chạy 2 Consumer
            </button>
            <button
              disabled={j.busy}
              onClick={() => {
                if (confirm("Đưa nhóm về một replica?")) cmd("scale/1");
              }}
            >
              Về 1
            </button>
            <button
              disabled={j.busy}
              onClick={() => {
                if (confirm("Dừng toàn bộ Inventory?")) cmd("scale/0");
              }}
            >
              Dừng tất cả
            </button>
          </div>
        </header>
        <Alert v={j.error || r.e || d.kafka_error} />
        <Table
          cols={["Consumer", "Container", "Thành viên", "Hành động"]}
          rows={arr(d.consumers).map((x) => {
            const on = x.container_status === "RUNNING";
            return [
              x.name,
              x.container_status,
              <Badge v={x.member_status} />,
              <button
                disabled={j.busy}
                onClick={() => cmd(x.name + "/" + (on ? "stop" : "start"))}
              >
                {on ? "Dừng" : "Bật"}
              </button>,
            ];
          })}
        />
      </section>
      <section>
        <header>
          <h2>Phân công partition</h2>
          <select value={topic} onChange={(e) => T(e.target.value)}>
            <option>orders.created</option>
            <option>payments.results</option>
          </select>
        </header>
        {arr(d.topics?.[topic]?.partitions).map((x) => (
          <div className="flow" key={x.partition}>
            <b>P{x.partition}</b>
            <small>
              Offset {fmt(x.committed_offset)} / {fmt(x.log_end_offset)} · Lag{" "}
              {fmt(x.lag)}
            </small>
            <i />
            <ArrowRight />
            <b>{x.consumer || "Chưa phân công"}</b>
          </div>
        ))}
      </section>
      <section>
        <header>
          <h2>Nhật ký nhóm</h2>
          <button onClick={h.reload}>
            <RefreshCw />
          </button>
        </header>
        <Alert v={h.e} />
        <Table
          cols={["Thời gian", "Sự kiện", "Consumer", "Chi tiết"]}
          rows={arr(h.d).map((x) => [
            when(x.timestamp),
            <Badge v={x.event_type} />,
            x.client_id,
            x.description,
          ])}
        />
      </section>
    </>
  );
}
function Cart({
  send,
  busy,
  replay,
  ps,
}: {
  send: any;
  busy: boolean;
  replay: boolean;
  ps: any[];
}) {
  const [items, set] = state([{ product_id: "", quantity: 1 }]),
    [result, R] = state("success");
  return (
    <form
      onSubmit={(e) => {
        e.preventDefault();
        send(replay ? { items } : { items, payment_result: result });
      }}
    >
      {items.map((x, i) => (
        <div className="row" key={i}>
          <label style={{ flex: 3 }}>
            Sản phẩm {i + 1}
            <select
              required
              value={x.product_id}
              onChange={(e) =>
                set(
                  items.map((y, k) =>
                    i === k ? { ...y, product_id: e.target.value } : y,
                  ),
                )
              }
            >
              {productOptions(
                ps,
                items.filter((_, k) => i !== k).map((y) => y.product_id),
              )}
            </select>
          </label>
          <label>
            Số lượng
            <input
              type="number"
              min={1}
              max={2147483647}
              required
              value={x.quantity || ""}
              onChange={(e) =>
                set(
                  items.map((y, k) =>
                    k === i ? { ...y, quantity: Number(e.target.value) } : y,
                  ),
                )
              }
            />
          </label>
          <button
            type="button"
            title="Bỏ dòng"
            disabled={items.length === 1}
            onClick={() => set(items.filter((_, k) => k !== i))}
          >
            <Trash2 />
          </button>
        </div>
      ))}
      {!replay && (
        <label>
          Thanh toán
          <select value={result} onChange={(e) => R(e.target.value)}>
            <option value="success">Thành công</option>
            <option value="failure">Thất bại</option>
          </select>
        </label>
      )}
      <div className="row">
        <button
          type="button"
          disabled={items.length >= ps.length}
          onClick={() => set([...items, { product_id: "", quantity: 1 }])}
        >
          <Plus />
          Thêm sản phẩm
        </button>
        <button className="primary" disabled={busy}>
          Đặt hàng
        </button>
      </div>
    </form>
  );
}
const getRows = (d: any) =>
  Array.isArray(d)
    ? d
    : arr(
        d?.items ??
          d?.children ??
          d?.child_orders ??
          d?.orders ??
          d?.products ??
          d?.comparison ??
          d?.stock_comparison ??
          d?.order_items ??
          d?.history ??
          d?.events ??
          d?.results ??
          d?.lines,
      );
function Multi({ replay }: { replay: boolean }) {
  const key = replay ? "rp" : "ds",
    base = replay ? "replay/sessions" : "distribution/orders";
  const [id, I] = saved(key, !replay),
    [ids, L] = saved(key + "list"),
    [res, set] = state<any>(null),
    j = job(),
    p = useData("products");
  const path = id ? base + "/" + enc(id) : "",
    r = useData(path),
    h = useData(path ? path + "/history" : ""),
    d = !replay ? r.d || res : r.d?.session_id === id && (!res || r.d.timestamp >= res.timestamp)
      ? r.d : res;
  const phase = d?.phase;
  const armed = phase === "ARMED";
  const steps = [
    ["FAULTY", "fault-off", "Tắt lỗi"],
    ["OFF", "prepare", "Chuẩn bị dữ liệu"],
    ["PREPARED", "reset-offset", "Reset offset"],
    ["RESET", "replay", "Replay"],
  ];
  const next = steps.find(([from]) => from === phase);
  const conflict = next && d?.external_change;
  const reason = !replay ? "" : j.busy ? "Đang xử lý yêu cầu, vui lòng đợi."
    : id && !d ? "Chưa đọc được phiên. Chờ tải hoặc chọn Bình thường."
    : conflict ? "Kho đã thay đổi ngoài phiên. Hãy chuyển về Bình thường để đặt đơn mới."
    : next ? "Hoàn tất khôi phục trước khi đặt tiếp. Bước tiếp theo: " + next[2] + "."
    : phase === "SENDING" ? "Đơn đang xử lý. Bấm Xem lại để cập nhật."
    : "";
  function select(x: string) {
    set(null);
    I(x);
  }
  function run(suffix: string, body?: any, newId = false, target = base) {
    j.run(async () => {
      const v = await post(target + suffix, body);
      set(v);
      if (newId) {
        let k = replay
          ? (v?.session_id ?? v?.session?.session_id)
          : (v?.parent_order_id ?? v?.order?.parent_order_id);
        if (!k)
          throw Error(
            "Thiếu mã trong phản hồi. Xem dữ liệu API trước khi gửi lại.",
          );
        I(k);
        L(
          [k, ...ids.split(",").filter((x) => x && x !== k)]
            .slice(0, 30)
            .join(","),
        );
      } else {
        r.reload();
        h.reload();
      }
      p.reload();
    });
  }
  return (
    <>
      <Alert v={j.error || p.e || r.e || h.e} />
      <div className="split">
        <section>
          <header>
            <h2>Đơn hàng mới</h2>
            <button title="Đọc tồn kho" onClick={p.reload}>
              <RefreshCw />
            </button>
          </header>
          {replay && (
            <>
              <div className="row">
                <span className={"tag " + (armed || phase === "FAULTY" ? "bad" : next ? "" : "good")}>
                  {armed || phase === "FAULTY" ? "Bật lỗi" : next ? "Đã tắt lỗi · Đang khôi phục" : "Bình thường"}
                </span>
                {armed || conflict || (id && !d) || phase === "SENDING" ? (
                  <button disabled={j.busy} onClick={() => select("")}>Về Bình thường</button>
                ) : !next && (
                  <button disabled={j.busy} className="dark" onClick={() => run("", undefined, true)}>
                    Bật lỗi
                  </button>
                )}
              </div>
              <p role="status">
                {reason || (armed ? "Đơn tiếp theo sẽ làm sai tồn kho trong Stock View UC04."
                  : "Đặt đơn trực tiếp. Mỗi đơn tạo một phiên mới và cập nhật tồn kho từ Kafka.")}
              </p>
            </>
          )}
          <Cart
            replay={replay}
            ps={arr(p.d)}
            busy={j.busy || !!reason}
            send={(body: any) => {
              if (!replay) run("", body, true);
              else if (armed) run("/" + enc(id) + "/orders", body);
              else if (!reason) run("", body, true, "replay/orders");
            }}
          />
          <small>
            Đơn sử dụng tồn kho thật của môi trường đang chọn. Số trong ngoặc là tồn kho
            lần đọc gần nhất.
          </small>
        </section>
        {replay ? (
          <section>
            <h2>Khôi phục Stock View</h2>
            <p>
              {phase === "REPLAYED" && d?.synced ? "Đã đồng bộ. Bạn có thể đặt đơn tiếp theo."
                : phase === "OFF" ? "Đã tắt lỗi. Dữ liệu sai vẫn được giữ đến bước chuẩn bị."
                : next ? reason : "Các bước mở lần lượt sau khi bật lỗi và đặt đơn được giữ kho."}
            </p>
            {steps.map(([from, x, label], i) => (
              <button
                className="step"
                disabled={phase !== from || j.busy || !!conflict}
                title={phase !== from ? "Cần hoàn thành bước trước" : undefined}
                key={x}
                onClick={() => run("/" + enc(id) + "/" + x)}
              >
                {i + 1} · {label}
                <ArrowRight />
              </button>
            ))}
          </section>
        ) : (
          <Services only />
        )}
      </div>
      <section>
        <header>
          <h2>{replay ? "Đối chiếu tồn kho" : "Kết quả phân phối"}</h2>
          <Badge v={d?.phase ?? d?.status ?? (j.busy ? "Đang gửi" : "—")} />
        </header>
        <form
          className="row"
          key={id}
          onSubmit={(ev) => {
            ev.preventDefault();
            const v = String(new FormData(ev.currentTarget).get("id")).trim();
            if (v !== id) select(v);
            else {
              r.reload();
              h.reload();
              p.reload();
            }
          }}
        >
          <input
            name="id"
            required
            list="history"
            defaultValue={id}
            placeholder={replay ? "Mã phiên" : "Mã đơn tổng"}
          />
          <datalist id="history">
            {ids.split(",").map((x) => (
              <option key={x} value={x} />
            ))}
          </datalist>
          <button disabled={j.busy}>
            <RefreshCw />
            Xem lại
          </button>
        </form>
        {replay ? (
          <Table
            cols={[
              "Sản phẩm",
              "Giữ hàng",
              "Inventory",
              "Stock View",
              "Lệch",
              "Partition",
              "Offset",
            ]}
            rows={getRows(d).map((x) => {
              let a =
                  x.source?.stock ??
                  x.inventory?.stock ??
                  x.inventory_stock ??
                  x.current_stock ??
                  x.stock,
                b =
                  x.stock_view?.stock ??
                  x.stock_view_uc04?.stock_after ??
                  x.stock_view?.stock_after ??
                  x.view_stock ??
                  x.stock_view_stock ??
                  x.stock_after;
              return [
                x.product_id,
                x.status === "REJECTED" ? "Từ chối" : x.reservation === "RESERVED" ? "Đã giữ" : x.status,
                a,
                b,
                a != null && b != null ? b - a : null,
                x.kafka?.partition ?? x.partition,
                x.kafka?.offset ?? x.event_offset ?? x.offset,
              ];
            })}
          />
        ) : (
          <Table
            cols={["Sản phẩm", "SL", "Thanh toán", "Inventory", "Notification"]}
            rows={getRows(d).map((x) => [
              x.product_id,
              x.quantity,
              <Badge v={x.payment ?? x.payment_result} />,
              x.inventory ?? x.status,
              x.notification,
            ])}
          />
        )}
        <Raw d={d} />
        {res && res !== d && <Raw d={res} />}
      </section>
      <section>
        <h2>Lịch sử</h2>
        <Table
          cols={["Thời gian", "Thao tác", "Trạng thái"]}
          rows={getRows(h.d).map((x) => [
            when(x.at ?? x.timestamp ?? x.created_at),
            x.action ?? x.event_type ?? x.order_id,
            x.result?.phase ?? x.details?.phase ?? x.phase ?? x.status ?? x.state,
          ])}
        />
        <Raw d={h.d} />
      </section>
    </>
  );
}
function App() {
  const page = () =>
      Math.min(5, Math.max(0, parseInt(location.hash.slice(1)) || 0)),
    [n, N] = state(page);
  const health = useData("health", 15000);
  effect(() => {
    window.onhashchange = () => {
      N(page());
      window.scrollTo(0, 0);
    };
  }, []);
  return (
    <>
      <aside>
        <div className="logo">
          <Network /> Kafka <em>Lab</em>
        </div>
        <small>NT132 · E-COMMERCE</small>
        <nav>
          {pages.map((x, i) => {
            const Icon = icons[i];
            return (
              <a href={"#" + i} key={x} className={n === i ? "selected" : ""}>
                <Icon size={18} />
                {x}
              </a>
            );
          })}
        </nav>
        <a href="/docs" target="_blank" rel="noreferrer">
          <BookOpen size={17} />
          Swagger UI
        </a>
      </aside>
      <main>
        <header>
          <div>
            <small>{n ? "USE CASE 0" + n : "TRUNG TÂM ĐIỀU KHIỂN"}</small>
            <h1>{pages[n]}</h1>
          </div>
          <Badge v={health.e ? "ERROR" : health.d?.status} />
        </header>
        <Alert v={health.e} />
        {
          [
            <Overview />,
            <section>
              <h2>Đồng bộ tồn kho bằng Debezium</h2>
              <p>
                Trang UC01 sẽ được bổ sung sau khi có API theo dõi thay đổi CDC.
              </p>
            </section>,
            <Sale />,
            <Rebalance />,
            <Multi key="rp" replay />,
            <Multi key="ds" replay={false} />,
          ][n]
        }
        <footer>
          NT132 · {health.d?.project || "Đang kiểm tra API"} · GMT+7
        </footer>
      </main>
    </>
  );
}
createRoot(document.getElementById("root")!).render(<App />);
