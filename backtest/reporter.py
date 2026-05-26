"""
reporter.py — Generates HTML report, trades CSV, and summary JSON for backtest results.

Outputs:
  - backtest/reports/backtest_report.html  — interactive Plotly charts + trade table
  - backtest/reports/trades.csv           — full trade log
  - backtest/reports/summary.json         — aggregate metrics
"""
from __future__ import annotations

import json
import logging
import os
from datetime import datetime
from pathlib import Path
from typing import Dict, List

logger = logging.getLogger("reporter")

REPORTS_DIR = Path(__file__).parent / "reports"
REPORTS_DIR.mkdir(exist_ok=True)


def generate(results: Dict, output_dir: Path = REPORTS_DIR) -> None:
    """Generate all report artifacts from backtest results."""
    output_dir.mkdir(parents=True, exist_ok=True)
    _write_csv(results["trades"], output_dir)
    _write_json(results["metrics"], results, output_dir)
    _write_html(results, output_dir)
    logger.info("Reports written to %s", output_dir)


# ── CSV ──────────────────────────────────────────────────────────────────────

def _write_csv(trades: List[dict], output_dir: Path) -> None:
    import csv
    path = output_dir / "trades.csv"
    if not trades:
        logger.warning("No trades to write")
        return

    fields = [
        "trade_id", "strategy", "direction", "regime", "vix_proxy",
        "entry_time", "exit_time", "entry_prem", "exit_prem",
        "sl_prem", "t1_prem", "strike", "lots", "bars_held",
        "t1_hit", "exit_reason", "pnl",
    ]
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        for t in trades:
            row = {k: t.get(k, "") for k in fields}
            # Flatten nested signal fields
            sig = t.get("signal", {})
            if isinstance(sig, dict):
                row.setdefault("regime",    sig.get("regime", ""))
                row.setdefault("vix_proxy", sig.get("vix_proxy", ""))
            writer.writerow(row)
    logger.info("Trades CSV → %s", path)


# ── JSON ──────────────────────────────────────────────────────────────────────

def _write_json(metrics: dict, results: dict, output_dir: Path) -> None:
    path = output_dir / "summary.json"
    summary = {
        "generated_at":       datetime.now().isoformat(),
        "symbol":             results.get("symbol", ""),
        "enabled_strategies": results.get("enabled_strategies", []),
        "metrics":            metrics,
        "daily_pnl":          results.get("daily_pnl", []),
    }
    with open(path, "w") as f:
        json.dump(summary, f, indent=2, default=str)
    logger.info("Summary JSON → %s", path)


# ── HTML ──────────────────────────────────────────────────────────────────────

def _write_html(results: dict, output_dir: Path) -> None:
    path = output_dir / "backtest_report.html"
    metrics     = results.get("metrics", {})
    trades      = results.get("trades", [])
    daily_pnl   = results.get("daily_pnl", [])
    symbol      = results.get("symbol", "")
    strategies  = results.get("enabled_strategies", [])

    # Equity curve data
    dates  = [str(d["date"])           for d in daily_pnl]
    equity = [d["equity"]              for d in daily_pnl]
    dpnl   = [d["pnl"]                for d in daily_pnl]

    # Per-strategy bar chart data
    per_strat = metrics.get("per_strategy", {})
    strat_names = list(per_strat.keys())
    strat_pnls  = [per_strat[s]["pnl"]      for s in strat_names]
    strat_wins  = [per_strat[s]["win_rate"]  for s in strat_names]
    strat_cnt   = [per_strat[s]["trades"]    for s in strat_names]

    # Trade table rows
    trade_rows = ""
    for t in sorted(trades, key=lambda x: str(x.get("entry_time", "")), reverse=True):
        pnl     = t.get("pnl", 0.0)
        pnl_cls = "profit" if pnl >= 0 else "loss"
        sig     = t.get("signal", {}) if isinstance(t.get("signal"), dict) else {}
        trade_rows += f"""
        <tr>
            <td>{t.get("strategy","")}</td>
            <td>{t.get("direction","")}</td>
            <td>{sig.get("regime", t.get("regime", ""))}</td>
            <td>{str(t.get("entry_time",""))[:16]}</td>
            <td>{str(t.get("exit_time",""))[:16]}</td>
            <td>₹{t.get("entry_prem", 0):.2f}</td>
            <td>₹{t.get("exit_prem", 0):.2f}</td>
            <td class="{pnl_cls}">₹{pnl:,.2f}</td>
            <td>{t.get("exit_reason","")}</td>
            <td>{t.get("bars_held","")}</td>
            <td>{"✓" if t.get("t1_hit") else "–"}</td>
        </tr>"""

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Backtest Report — {symbol} | Dhan Scalping Engine</title>
<script src="https://cdn.plot.ly/plotly-latest.min.js"></script>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700&display=swap" rel="stylesheet">
<style>
  :root {{
    --bg: #0d0f14; --surface: #161921; --surface2: #1e2330;
    --accent: #6c63ff; --accent2: #00d4aa; --accent3: #ff6b6b;
    --text: #e2e8f0; --text-muted: #64748b; --border: #2a3044;
    --profit: #00d4aa; --loss: #ff6b6b;
  }}
  * {{ margin:0; padding:0; box-sizing:border-box; }}
  body {{ font-family:'Inter',sans-serif; background:var(--bg); color:var(--text); min-height:100vh; }}
  .header {{ background:linear-gradient(135deg,#1a1f35 0%,#0d0f14 100%);
             border-bottom:1px solid var(--border); padding:28px 40px; }}
  .header h1 {{ font-size:1.8rem; font-weight:700; background:linear-gradient(90deg,#6c63ff,#00d4aa);
                -webkit-background-clip:text; -webkit-text-fill-color:transparent; }}
  .header p  {{ color:var(--text-muted); margin-top:4px; font-size:0.9rem; }}
  .container {{ max-width:1400px; margin:0 auto; padding:32px 40px; }}
  .metrics-grid {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(180px,1fr));
                   gap:16px; margin-bottom:32px; }}
  .metric-card {{ background:var(--surface); border:1px solid var(--border); border-radius:12px;
                  padding:20px 24px; transition:transform .2s; }}
  .metric-card:hover {{ transform:translateY(-2px); }}
  .metric-card .label {{ font-size:0.75rem; text-transform:uppercase; letter-spacing:.08em;
                          color:var(--text-muted); margin-bottom:8px; }}
  .metric-card .value {{ font-size:1.6rem; font-weight:700; }}
  .metric-card .value.profit {{ color:var(--profit); }}
  .metric-card .value.loss   {{ color:var(--loss); }}
  .metric-card .value.neutral {{ color:var(--accent); }}
  .chart-grid {{ display:grid; grid-template-columns:2fr 1fr; gap:20px; margin-bottom:32px; }}
  .chart-box  {{ background:var(--surface); border:1px solid var(--border); border-radius:12px; padding:20px; }}
  .chart-box h2 {{ font-size:1rem; font-weight:600; margin-bottom:16px; color:var(--text-muted); }}
  .strat-grid {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(280px,1fr));
                  gap:16px; margin-bottom:32px; }}
  .strat-card {{ background:var(--surface); border:1px solid var(--border); border-radius:12px; padding:20px; }}
  .strat-card h3 {{ font-weight:600; margin-bottom:12px; color:var(--accent); }}
  .strat-stat {{ display:flex; justify-content:space-between; padding:6px 0;
                  border-bottom:1px solid var(--border); font-size:0.875rem; }}
  .strat-stat:last-child {{ border-bottom:none; }}
  .table-section {{ background:var(--surface); border:1px solid var(--border); border-radius:12px; overflow:hidden; }}
  .table-section h2 {{ padding:20px 24px; font-size:1rem; border-bottom:1px solid var(--border); }}
  .table-wrap {{ overflow-x:auto; max-height:520px; }}
  table {{ width:100%; border-collapse:collapse; font-size:0.82rem; }}
  thead th {{ background:var(--surface2); padding:12px 14px; text-align:left;
               font-weight:600; color:var(--text-muted); position:sticky; top:0; z-index:1; }}
  tbody tr {{ border-bottom:1px solid var(--border); transition:background .15s; }}
  tbody tr:hover {{ background:var(--surface2); }}
  td {{ padding:10px 14px; }}
  .profit {{ color:var(--profit); font-weight:500; }}
  .loss   {{ color:var(--loss);   font-weight:500; }}
  .badge  {{ display:inline-block; padding:2px 8px; border-radius:4px; font-size:0.75rem;
              font-weight:500; background:rgba(108,99,255,.15); color:var(--accent); }}
  .footer {{ text-align:center; padding:40px; color:var(--text-muted); font-size:0.8rem; }}
</style>
</head>
<body>
<div class="header">
  <h1>📈 Dhan Scalping Engine — Backtest Report</h1>
  <p>Symbol: <strong>{symbol}</strong> &nbsp;|&nbsp;
     Strategies: <strong>{', '.join(strategies)}</strong> &nbsp;|&nbsp;
     Generated: {datetime.now().strftime('%Y-%m-%d %H:%M')}</p>
</div>

<div class="container">

  <!-- Metrics Grid -->
  <div class="metrics-grid">
    <div class="metric-card">
      <div class="label">Total P&amp;L</div>
      <div class="value {'profit' if metrics.get('total_pnl',0)>=0 else 'loss'}">
        ₹{metrics.get('total_pnl',0):,.0f}
      </div>
    </div>
    <div class="metric-card">
      <div class="label">Total Trades</div>
      <div class="value neutral">{metrics.get('total_trades',0)}</div>
    </div>
    <div class="metric-card">
      <div class="label">Win Rate</div>
      <div class="value {'profit' if metrics.get('win_rate',0)>=50 else 'loss'}">
        {metrics.get('win_rate',0):.1f}%
      </div>
    </div>
    <div class="metric-card">
      <div class="label">Profit Factor</div>
      <div class="value {'profit' if metrics.get('profit_factor',0)>=1 else 'loss'}">
        {metrics.get('profit_factor',0):.2f}x
      </div>
    </div>
    <div class="metric-card">
      <div class="label">Sharpe Ratio</div>
      <div class="value {'profit' if metrics.get('sharpe',0)>=1 else 'neutral'}">
        {metrics.get('sharpe',0):.2f}
      </div>
    </div>
    <div class="metric-card">
      <div class="label">Max Drawdown</div>
      <div class="value loss">₹{metrics.get('max_drawdown',0):,.0f}
        <span style="font-size:.9rem">({metrics.get('max_drawdown_pct',0):.1f}%)</span>
      </div>
    </div>
    <div class="metric-card">
      <div class="label">T1 Hit Rate</div>
      <div class="value profit">{metrics.get('t1_hit_rate',0):.1f}%</div>
    </div>
    <div class="metric-card">
      <div class="label">SL Hit Rate</div>
      <div class="value loss">{metrics.get('sl_hit_rate',0):.1f}%</div>
    </div>
    <div class="metric-card">
      <div class="label">Avg Hold (bars)</div>
      <div class="value neutral">{metrics.get('avg_hold_bars',0):.1f}</div>
    </div>
  </div>

  <!-- Charts Row -->
  <div class="chart-grid">
    <div class="chart-box">
      <h2>Equity Curve</h2>
      <div id="equity-chart" style="height:320px;"></div>
    </div>
    <div class="chart-box">
      <h2>Daily P&amp;L</h2>
      <div id="daily-chart" style="height:320px;"></div>
    </div>
  </div>

  <!-- Strategy Charts -->
  <div class="chart-grid" style="margin-bottom:32px;">
    <div class="chart-box">
      <h2>P&amp;L by Strategy</h2>
      <div id="strat-pnl-chart" style="height:280px;"></div>
    </div>
    <div class="chart-box">
      <h2>Win Rate by Strategy</h2>
      <div id="strat-win-chart" style="height:280px;"></div>
    </div>
  </div>

  <!-- Per-Strategy Cards -->
  <div class="strat-grid">
    {''.join([f"""
    <div class="strat-card">
      <h3>{s}</h3>
      <div class="strat-stat"><span>Trades</span><span>{per_strat[s]['trades']}</span></div>
      <div class="strat-stat"><span>P&L</span>
        <span class="{'profit' if per_strat[s]['pnl']>=0 else 'loss'}">₹{per_strat[s]['pnl']:,.0f}</span></div>
      <div class="strat-stat"><span>Win Rate</span><span>{per_strat[s]['win_rate']:.1f}%</span></div>
    </div>""" for s in strat_names])}
  </div>

  <!-- Trade Table -->
  <div class="table-section">
    <h2>📋 Trade Log ({len(trades)} trades)</h2>
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Strategy</th><th>Dir</th><th>Regime</th>
            <th>Entry Time</th><th>Exit Time</th>
            <th>Entry ₹</th><th>Exit ₹</th>
            <th>P&L</th><th>Exit Reason</th><th>Bars</th><th>T1</th>
          </tr>
        </thead>
        <tbody>{trade_rows}</tbody>
      </table>
    </div>
  </div>
</div>

<div class="footer">
  Dhan Scalping Engine Backtester &nbsp;|&nbsp; Results are simulated using Black-Scholes option pricing
</div>

<script>
const plotCfg = {{responsive:true, displayModeBar:false}};
const paperBg = '#161921', plotBg = '#161921', fontClr = '#64748b';
const baseLayout = {{
  paper_bgcolor:paperBg, plot_bgcolor:plotBg,
  font:{{color:fontClr, family:'Inter'}},
  margin:{{t:10,r:10,b:40,l:60}},
  xaxis:{{gridcolor:'#2a3044', zerolinecolor:'#2a3044'}},
  yaxis:{{gridcolor:'#2a3044', zerolinecolor:'#2a3044'}},
}};

// Equity Curve
Plotly.newPlot('equity-chart', [{{
  x: {json.dumps(dates)}, y: {json.dumps(equity)},
  type:'scatter', mode:'lines', name:'Equity',
  line:{{color:'#6c63ff', width:2}},
  fill:'tozeroy', fillcolor:'rgba(108,99,255,0.08)'
}}], {{...baseLayout, yaxis:{{...baseLayout.yaxis, tickprefix:'₹', tickformat:',.0f'}}}}, plotCfg);

// Daily P&L bar chart
const dpnlColors = {json.dumps(dpnl)}.map(v => v >= 0 ? '#00d4aa' : '#ff6b6b');
Plotly.newPlot('daily-chart', [{{
  x: {json.dumps(dates)}, y: {json.dumps(dpnl)},
  type:'bar', name:'Daily P&L',
  marker:{{color: dpnlColors}},
}}], {{...baseLayout, yaxis:{{...baseLayout.yaxis, tickprefix:'₹', tickformat:',.0f'}}}}, plotCfg);

// Strategy P&L
Plotly.newPlot('strat-pnl-chart', [{{
  x: {json.dumps(strat_names)}, y: {json.dumps(strat_pnls)},
  type:'bar', name:'P&L',
  marker:{{color: {json.dumps(strat_pnls)}.map(v => v >= 0 ? '#00d4aa' : '#ff6b6b')}},
}}], {{...baseLayout, yaxis:{{...baseLayout.yaxis, tickprefix:'₹', tickformat:',.0f'}}}}, plotCfg);

// Strategy Win Rate
Plotly.newPlot('strat-win-chart', [{{
  x: {json.dumps(strat_names)}, y: {json.dumps(strat_wins)},
  type:'bar', name:'Win Rate',
  marker:{{color:'#6c63ff'}},
}}], {{...baseLayout, yaxis:{{...baseLayout.yaxis, ticksuffix:'%', range:[0,100]}}}}, plotCfg);
</script>
</body>
</html>"""

    with open(path, "w", encoding="utf-8") as f:
        f.write(html)
    logger.info("HTML report → %s", path)
