(function () {
  const state = {
    period: "daily",
    botFiltered: true,
    request: null,
    timezone: "Asia/Shanghai",
  };

  function pad(n) {
    return String(n).padStart(2, "0");
  }

  function fmtNum(val) {
    return Number(val || 0).toLocaleString("en-US");
  }

  function fmtFloat(val) {
    const n = Number(val || 0);
    return n.toLocaleString("en-US", { minimumFractionDigits: 1, maximumFractionDigits: 1 });
  }

  function fmtCompact(val) {
    const n = Number(val || 0);
    if (n >= 1_000_000) return (n / 1_000_000).toFixed(2) + "M";
    if (n >= 1_000) return (n / 1_000).toFixed(1) + "K";
    return String(n);
  }

  function esc(str) {
    return String(str ?? "")
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;")
      .replaceAll('"', "&quot;");
  }

  function githubRepoUrl(repoName) {
    const parts = String(repoName ?? "").split("/");
    if (parts.length !== 2 || !/^[a-zA-Z0-9-]+$/.test(parts[0]) ||
        !/^[a-zA-Z0-9_.-]+$/.test(parts[1]) || [".", ".."].includes(parts[1])) {
      return "";
    }
    return "https://github.com/" + parts.join("/");
  }

  function setAdminLink(id, value) {
    const link = document.getElementById(id);
    const url = URL.canParse(value) ? new URL(value) : null;
    if (url && ["http:", "https:"].includes(url.protocol)) {
      link.href = url.href;
      link.hidden = false;
    } else {
      link.removeAttribute("href");
      link.hidden = true;
    }
  }

  let clock = new Intl.DateTimeFormat("en-GB", {
    timeZone: state.timezone, hour: "2-digit", minute: "2-digit", second: "2-digit",
    hourCycle: "h23",
  });

  // Use the same calendar as the Flink partitions and the daily API.
  function updateClockAndTimers() {
    const [h, m, s] = clock.format(new Date()).split(":").map(Number);

    document.getElementById("utc8-clock").textContent = `${pad(h)}:${pad(m)}:${pad(s)}`;

    const secIn5Min = (m % 5) * 60 + s;
    const remRefresh = 300 - secIn5Min;
    document.getElementById("refresh-timer").textContent = `${pad(Math.floor(remRefresh / 60))}:${pad(remRefresh % 60)}`;

    const secToday = h * 3600 + m * 60 + s;
    const remReset = 86400 - secToday;
    const rh = Math.floor(remReset / 3600);
    const rm = Math.floor((remReset % 3600) / 60);
    const rs = remReset % 60;
    document.getElementById("reset-timer").textContent = `${pad(rh)}:${pad(rm)}:${pad(rs)}`;
  }

  function renderSparkline(trend) {
    const svg = document.getElementById("kpi-sparkline");
    if (!trend || trend.length === 0) {
      svg.innerHTML = `<polyline points="2,20 94,20" stroke="currentColor" stroke-width="1.5" opacity="0.3"></polyline>`;
      return;
    }
    const vals = trend.map((p) => Number(p.total_events || 0));
    const min = Math.min(...vals);
    const max = Math.max(...vals);
    const span = max - min || 1;
    const pts = vals.map((v, i) => {
      const x = vals.length === 1 ? 48 : 2 + (i * 90) / (vals.length - 1);
      const y = 24 - ((v - min) * 20) / span;
      return `${x.toFixed(1)},${y.toFixed(1)}`;
    });
    const last = pts[pts.length - 1].split(",");
    svg.innerHTML = `
      <polyline points="${pts.join(" ")}" stroke="currentColor" stroke-linecap="square" stroke-linejoin="miter" stroke-width="1.75"></polyline>
      <circle cx="${last[0]}" cy="${last[1]}" fill="#006e2d" r="2.2"></circle>
    `;
  }

  function renderDonut(overview) {
    const categories = [
      { key: "engagement_events", pctId: "cat-engagement-pct", color: "#000000" },
      { key: "code_events", pctId: "cat-code-pct", color: "#006e2d" },
      { key: "collaboration_events", pctId: "cat-collab-pct", color: "#e45405" },
      { key: "release_events", pctId: "cat-release-pct", color: "#77767b" },
      { key: "other_events", pctId: "cat-other-pct", color: "#c8c5cb" },
    ];

    const total = categories.reduce((acc, c) => acc + Number(overview[c.key] || 0), 0);
    document.getElementById("donut-total-label").textContent = fmtCompact(total);

    const circumference = 2 * Math.PI * 38; // ~238.76
    let offset = 0;
    const circles = ['<circle cx="50" cy="50" fill="none" r="38" stroke="#eeeeef" stroke-width="12"></circle>'];

    categories.forEach((c) => {
      const val = Number(overview[c.key] || 0);
      const pct = total > 0 ? Math.round((val * 100) / total) : 0;
      document.getElementById(c.pctId).textContent = `${pct}%`;

      if (total > 0 && val > 0) {
        const segLen = (val / total) * circumference;
        circles.push(
          `<circle cx="50" cy="50" fill="none" r="38" stroke="${c.color}" stroke-dasharray="${segLen.toFixed(2)} ${circumference.toFixed(2)}" stroke-dashoffset="${(-offset).toFixed(2)}" stroke-width="12"></circle>`
        );
        offset += segLen;
      }
    });

    document.getElementById("donut-svg").innerHTML = circles.join("");
  }

  function renderTrendChart(trend, period) {
    const svg = document.getElementById("trend-svg");
    const axis = document.getElementById("trend-axis");
    document.getElementById("trend-title").textContent =
      period === "daily" ? "24 小时实时热度与事件走势" : "周期每日热度与事件走势";

    const grid = `
      <line stroke="#e8e8e9" stroke-width="1" x1="0" x2="600" y1="20" y2="20"></line>
      <line stroke="#e8e8e9" stroke-width="1" x1="0" x2="600" y1="55" y2="55"></line>
      <line stroke="#e8e8e9" stroke-width="1" x1="0" x2="600" y1="90" y2="90"></line>
      <line stroke="#c8c5cb" stroke-dasharray="3 3" stroke-width="1" x1="10" x2="10" y1="10" y2="110"></line>
    `;

    if (!trend || trend.length === 0) {
      svg.innerHTML = grid;
      axis.innerHTML = "<span>暂无趋势点位</span>";
      return;
    }

    const heats = trend.map((p) => Number(p.total_heat_score || 0));
    const events = trend.map((p) => Number(p.total_events || 0));
    const maxHeat = Math.max(...heats, 1);
    const maxEvt = Math.max(...events, 1);

    const n = trend.length;
    const xAt = (i) => (n === 1 ? 300 : 12 + (i * 576) / (n - 1));
    const yHeat = (v) => 108 - (v * 90) / maxHeat;
    const yEvt = (v) => 108 - (v * 82) / maxEvt;

    const heatPts = heats.map((v, i) => `${xAt(i).toFixed(1)},${yHeat(v).toFixed(1)}`);
    const evtPts = events.map((v, i) => `${xAt(i).toFixed(1)},${yEvt(v).toFixed(1)}`);
    const areaPts = [...heatPts, `${xAt(n - 1).toFixed(1)},110`, `${xAt(0).toFixed(1)},110`];
    const lastHeat = heatPts[n - 1].split(",");

    svg.innerHTML = `
      ${grid}
      ${n > 1 ? `<polygon fill="#18181b" fill-opacity="0.06" points="${areaPts.join(" ")}"></polygon>` : ""}
      ${n > 1 ? `<polyline fill="none" points="${heatPts.join(" ")}" stroke="#000000" stroke-width="2"></polyline>` : ""}
      ${n > 1 ? `<polyline fill="none" points="${evtPts.join(" ")}" stroke="#006e2d" stroke-dasharray="4 2" stroke-width="1.5"></polyline>` : ""}
      <circle cx="${lastHeat[0]}" cy="${lastHeat[1]}" fill="#e45405" r="3.8"></circle>
    `;

    if (n === 1) {
      axis.innerHTML = `<span>${esc(trend[0].label)} (累计点位)</span>`;
    } else {
      const step = Math.max(1, Math.floor((n - 1) / 5));
      const labels = [];
      for (let i = 0; i < n; i += step) {
        labels.push(`<span>${esc(trend[i].label)}</span>`);
      }
      if ((n - 1) % step !== 0) {
        labels.push(`<span class="text-on-tertiary-container font-semibold">${esc(trend[n - 1].label)} (最新)</span>`);
      }
      axis.innerHTML = labels.join("");
    }
  }

  function renderRanking(ranking, meta) {
    document.getElementById("ranking-title").textContent = meta.period_label || "热榜";
    document.getElementById("ranking-subtitle").textContent = meta.period_subtitle || "";
    document.getElementById("ranking-bot-pill").textContent = meta.bot_filtered ? "仅人类开发者" : "含 Bot 机器人";

    const tbody = document.getElementById("ranking-tbody");
    if (!ranking || ranking.length === 0) {
      tbody.innerHTML = '<tr><td class="py-6 text-center text-on-surface-variant" colspan="7">当前周期暂无排行数据</td></tr>';
      return;
    }

    const maxScore = Math.max(...ranking.map((r) => Number(r.total_heat_score || 0)), 1);
    tbody.innerHTML = ranking
      .map((r) => {
        const rank = Number(r.rank_no || 0);
        const top3 = rank <= 3;
        const rankCls = top3 ? "font-bold text-on-tertiary-container" : "font-semibold text-on-surface-variant";
        const barColor = top3 ? "bg-on-tertiary-container" : "bg-primary";
        const pct = Math.max(4, Math.min(100, Math.round((Number(r.total_heat_score || 0) * 100) / maxScore)));
        const prPush = Number(r.pr_events || 0) + Number(r.push_events || 0);
        const lang = r.language && r.language !== "Unknown" ? esc(r.language) : "Unknown";
        const repoUrl = githubRepoUrl(r.repo_name);

        return `
          <tr class="hover:bg-surface-container-low/70 transition-colors">
            <td class="py-2.5 pr-2 font-label ${rankCls} tabular-nums">#${pad(rank)}</td>
            <td class="py-2.5 px-2">
              <div class="flex items-center gap-2">
                <span class="${top3 ? "font-semibold" : "font-medium"} text-on-surface">${esc(r.repo_name)}</span>
                <span class="px-1.5 py-0.5 rounded bg-surface-container text-[10px] font-label text-on-surface-variant">${lang}</span>
              </div>
            </td>
            <td class="py-2.5 px-2">
              <div class="flex items-center gap-2">
                <span class="font-label ${top3 ? "font-semibold" : ""} text-on-surface tabular-nums w-14">${fmtFloat(r.total_heat_score)}</span>
                <div class="flex-1 h-1.5 bg-surface-container rounded overflow-hidden">
                  <div class="h-full ${barColor}" style="width: ${pct}%"></div>
                </div>
              </div>
            </td>
            <td class="py-2.5 px-2 text-right font-label font-semibold text-secondary tabular-nums">+${fmtNum(r.star_events)}</td>
            <td class="py-2.5 px-2 text-right font-label text-on-surface tabular-nums">+${fmtNum(r.fork_events)}</td>
            <td class="py-2.5 px-2 text-right font-label text-on-surface-variant tabular-nums">${fmtNum(prPush)}</td>
            <td class="py-2.5 pl-2 text-right">
              ${repoUrl ? `<a class="text-on-surface-variant hover:text-on-surface" href="${repoUrl}" target="_blank" rel="noopener noreferrer" title="在 GitHub 打开">
                <span class="material-symbols-outlined text-[15px]">open_in_new</span>
              </a>` : ""}
            </td>
          </tr>
        `;
      })
      .join("");
  }

  function renderLanguages(languages, period) {
    document.getElementById("lang-unit-badge").textContent = period === "daily" ? "STARS / REPOS" : "HEAT / REPOS";
    const el = document.getElementById("languages-list");
    if (!languages || languages.length === 0) {
      el.innerHTML = '<div class="text-on-surface-variant">暂无语言统计</div>';
      return;
    }
    const maxPrimary = Math.max(...languages.map((l) => Number(l.primary_metric || 0)), 1);
    el.innerHTML = languages
      .map((l) => {
        const pct = Math.max(4, Math.min(100, Math.round((Number(l.primary_metric || 0) * 100) / maxPrimary)));
        const highlight = l.language === "Rust" || Number(l.rank_no) === 1;
        const barCls = Number(l.rank_no) === 1 ? "bg-primary" : highlight ? "bg-on-tertiary-container" : "bg-primary";
        const valText =
          l.metric_label === "★"
            ? `${fmtNum(l.primary_metric)} ★ · ${fmtNum(l.secondary_metric)}`
            : `${fmtFloat(l.primary_metric)} (${l.heat_share_pct ?? 0}%) · ${fmtNum(l.secondary_metric)}`;
        return `
          <div>
            <div class="flex justify-between mb-1">
              <span class="font-medium text-on-surface">${esc(l.language)}</span>
              <span class="font-label text-on-surface-variant tabular-nums">${valText}</span>
            </div>
            <div class="w-full h-1.5 bg-surface-container rounded overflow-hidden">
              <div class="h-full ${barCls}" style="width: ${pct}%"></div>
            </div>
          </div>
        `;
      })
      .join("");
  }

  function renderRisingRepos(repos) {
    const el = document.getElementById("rising-list");
    if (!repos || repos.length === 0) {
      el.innerHTML = '<div class="py-2 text-on-surface-variant">暂无新星仓库</div>';
      return;
    }
    el.innerHTML = repos
      .map((r, idx) => {
        const padCls = idx === 0 ? "pb-2" : idx === repos.length - 1 ? "pt-2" : "py-2";
        const badgeCls =
          idx < 2
            ? "text-on-tertiary-container bg-tertiary-fixed/60"
            : "text-secondary bg-secondary-container/40";
        const repoUrl = githubRepoUrl(r.repo_name);
        const name = esc(r.repo_name);
        return `
          <div class="${padCls} flex items-center justify-between gap-2">
            <div class="min-w-0">
              ${repoUrl ? `<a class="font-medium text-on-surface hover:underline truncate block"
                href="${repoUrl}" target="_blank" rel="noopener noreferrer">${name}</a>` : `<span class="truncate block">${name}</span>`}
              <div class="font-label text-[10px] text-on-surface-variant">${esc(r.language)} · Fork/Star ${Number(r.fork_to_star_ratio || 0).toFixed(2)}</div>
            </div>
            <span class="font-label text-[11px] font-semibold ${badgeCls} px-2 py-0.5 rounded shrink-0 tabular-nums">+${fmtNum(Math.round(Number(r.stars_per_day || 0)))}/天</span>
          </div>
        `;
      })
      .join("");
  }

  function renderTopics(topics) {
    const el = document.getElementById("topics-list");
    if (!topics || topics.length === 0) {
      el.innerHTML = '<span class="text-xs text-on-surface-variant">暂无 Topic 数据</span>';
      return;
    }
    el.innerHTML = topics
      .map((t, idx) => {
        const cntCls = idx < 2 ? "text-on-tertiary-container" : idx === 2 ? "text-secondary" : "text-on-surface-variant";
        return `<span class="px-2.5 py-1 rounded bg-surface-container-low border border-outline-variant/60 font-label text-xs text-on-surface tabular-nums">${esc(t.topic)} <strong class="${cntCls} ml-1">${fmtNum(t.repo_count)}</strong></span>`;
      })
      .join("");
  }

  function renderPipeline(pipeline) {
    const flink = pipeline.flink || {};
    setAdminLink("flink-ui-link", pipeline.flink_ui_url);
    setAdminLink("hdfs-ui-link", pipeline.hdfs_ui_url);

    const healthy = flink.status === "HEALTHY";
    const badge = document.getElementById("pipeline-status-badge");
    badge.className = `flex items-center gap-1 font-label text-[11px] font-medium ${healthy ? "text-secondary" : "text-on-tertiary-container"}`;
    badge.innerHTML = `<span class="w-1.5 h-1.5 rounded-full ${healthy ? "bg-secondary" : "bg-on-tertiary-container"}"></span>${esc(flink.status || "UNKNOWN")}`;

    document.getElementById("pipe-partition").textContent = pipeline.current_partition || "-";
    document.getElementById("pipe-dedup-rate").textContent = `${Number(pipeline.dedup_hit_rate_pct ?? 100).toFixed(1)}%`;
    document.getElementById("pipe-dirty-count").textContent = `${fmtNum(pipeline.dirty_record_count)} 条`;

    const ckptEl = document.getElementById("pipe-checkpoint");
    if (flink.status === "HEALTHY") {
      ckptEl.textContent = `正常 (${fmtNum(flink.completed_checkpoints)} 次)`;
      ckptEl.className = "font-label font-semibold text-secondary tabular-nums";
    } else {
      ckptEl.textContent = flink.job_state || "未连接";
      ckptEl.className = "font-label font-semibold text-on-tertiary-container tabular-nums";
    }
  }

  function renderDashboard(data) {
    const ov = data.overview || {};
    const meta = data.meta || {};
    const isDaily = meta.period === "daily";
    if (meta.timezone && meta.timezone !== state.timezone) {
      clock = new Intl.DateTimeFormat("en-GB", {
        timeZone: meta.timezone, hour: "2-digit", minute: "2-digit", second: "2-digit",
        hourCycle: "h23",
      });
      state.timezone = meta.timezone;
      document.getElementById("clock-zone").textContent = state.timezone;
    }
    const updatedMs = Date.parse(meta.updated_at);
    document.getElementById("ranking-updated").textContent = Number.isFinite(updatedMs)
      ? `最近计算 ${new Date(updatedMs).toLocaleString("zh-CN", { timeZone: state.timezone })}`
      : "等待本周期数据";

    document.getElementById("header-latency").textContent = `${Math.round(Number(ov.avg_ingest_latency_ms || 0))} ms`;
    document.getElementById("kpi-events-title").textContent = isDaily ? "今日采样事件数" : "周期采样事件数";
    document.getElementById("kpi-heat-title").textContent = isDaily ? "今日采样热度总分" : "周期热度总分";
    document.getElementById("kpi-repos-title").textContent = isDaily ? "今日活跃仓库数" : "周期活跃仓库数";
    document.getElementById("kpi-events-badge").textContent = isDaily ? "STREAMING" : meta.period_key;

    document.getElementById("kpi-total-events").textContent = fmtNum(ov.total_events);
    document.getElementById("kpi-total-heat").textContent = fmtFloat(ov.total_heat_score);
    document.getElementById("kpi-active-repos").textContent = fmtNum(ov.active_repo_count);

    const starForkTotal = Number(ov.star_events || 0) + Number(ov.fork_events || 0);
    document.getElementById("kpi-star-fork-total").textContent = fmtNum(starForkTotal);
    document.getElementById("kpi-star-fork-split").textContent = `Star ${fmtNum(ov.star_events)} · Fork ${fmtNum(ov.fork_events)}`;

    const total = Number(ov.total_events || 0);
    const human = Number(ov.human_events || 0);
    const bot = Number(ov.bot_events || 0);
    const humanPct = total > 0 ? ((human * 100) / total).toFixed(1) : "0.0";
    const botPct = total > 0 ? ((bot * 100) / total).toFixed(1) : "0.0";

    document.getElementById("kpi-human-bot-ratio").textContent = `人类 ${humanPct}% · Bot ${botPct}%`;
    document.getElementById("human-bar").style.width = `${humanPct}%`;
    document.getElementById("bot-bar").style.width = `${botPct}%`;
    document.getElementById("human-pct").textContent = `${humanPct}%`;
    document.getElementById("bot-pct").textContent = `${botPct}%`;
    document.getElementById("human-count").textContent = `${fmtNum(human)} 事件`;
    document.getElementById("bot-count").textContent = `${fmtNum(bot)} 事件`;
    document.getElementById("bot-ratio-badge").textContent = isDaily ? "24H RATIO" : meta.period_key;

    const heatDelta = ov.heat_delta_pct;
    document.getElementById("kpi-heat-delta").textContent =
      heatDelta === null || heatDelta === undefined ? (isDaily ? "LIVE" : "SPARK") : `${heatDelta >= 0 ? "+" : ""}${heatDelta}%`;
    const repoDelta = ov.active_repo_delta_pct;
    document.getElementById("kpi-repos-delta").textContent =
      repoDelta === null || repoDelta === undefined ? (isDaily ? "ACTIVE" : "DEDUP") : `${repoDelta >= 0 ? "+" : ""}${repoDelta}%`;

    renderSparkline(data.trend || []);
    renderDonut(ov);
    renderRanking(data.ranking || [], meta);
    renderTrendChart(data.trend || [], state.period);
    renderLanguages(data.languages || [], state.period);
    renderRisingRepos(data.rising_repos || []);
    renderTopics(data.topics || []);
    renderPipeline(data.pipeline || {});
  }

  async function loadDashboard() {
    state.request?.abort();
    const request = new AbortController();
    state.request = request;
    const banner = document.getElementById("error-banner");
    try {
      const url = `/api/dashboard?period=${encodeURIComponent(state.period)}&bot_filtered=${state.botFiltered ? 1 : 0}`;
      const resp = await fetch(url, { signal: request.signal });
      if (!resp.ok) {
        throw new Error(`HTTP ${resp.status}`);
      }
      const data = await resp.json();
      if (state.request !== request) return;
      banner.classList.add("hidden");
      renderDashboard(data);
    } catch (err) {
      if (state.request !== request) return;
      document.getElementById("error-banner-text").textContent = `无法加载大屏数据 (${err.message})`;
      banner.classList.remove("hidden");
    } finally {
      if (state.request === request) state.request = null;
    }
  }

  // Event bindings
  const tabs = document.querySelectorAll(".period-tab");
  tabs.forEach((tab) => {
    tab.addEventListener("click", () => {
      state.period = tab.dataset.period;
      tabs.forEach((t) => {
        t.className = "period-tab px-3 py-1 rounded text-xs font-headline tracking-tight text-on-surface-variant hover:bg-surface-container-lowest/60 transition-colors duration-150";
      });
      tab.className = "period-tab px-3 py-1 rounded text-xs font-headline tracking-tight text-primary font-semibold bg-surface-container-lowest border border-outline-variant/80 transition-colors duration-150";
      loadDashboard();
    });
  });

  const botToggle = document.getElementById("bot-toggle");
  const botTrack = document.getElementById("bot-toggle-track");
  botToggle.addEventListener("click", () => {
    state.botFiltered = !state.botFiltered;
    botToggle.setAttribute("aria-checked", String(state.botFiltered));
    if (state.botFiltered) {
      botTrack.classList.remove("bg-outline-variant", "justify-start");
      botTrack.classList.add("bg-secondary", "justify-end");
    } else {
      botTrack.classList.remove("bg-secondary", "justify-end");
      botTrack.classList.add("bg-outline-variant", "justify-start");
    }
    loadDashboard();
  });

  document.getElementById("manual-refresh").addEventListener("click", loadDashboard);
  document.getElementById("error-retry-btn").addEventListener("click", loadDashboard);

  updateClockAndTimers();
  setInterval(updateClockAndTimers, 1000);
  setInterval(loadDashboard, 60000);
  loadDashboard();
})();
