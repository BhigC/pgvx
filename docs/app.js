(() => {
  // =========================
  // 1. Sticky Glass Navbar + Mobile Drawer
  // =========================
  const navHeader = document.getElementById("navHeader");
  const mobileMenuBtn = document.getElementById("mobileMenuBtn");
  const mobileDrawer = document.getElementById("mobileDrawer");

  const onScroll = () => {
    if (window.scrollY > 18) {
      navHeader.classList.add("elevated");
    } else {
      navHeader.classList.remove("elevated");
    }
  };
  window.addEventListener("scroll", onScroll, { passive: true });
  onScroll();

  mobileMenuBtn.addEventListener("click", () => {
    const open = mobileDrawer.classList.toggle("open");
    mobileMenuBtn.setAttribute("aria-expanded", String(open));
  });

  mobileDrawer.querySelectorAll("a").forEach((link) => {
    link.addEventListener("click", () => {
      mobileDrawer.classList.remove("open");
      mobileMenuBtn.setAttribute("aria-expanded", "false");
    });
  });

  // =========================
  // 2. Hero Atmospheric Glow Canvas
  // =========================
  const canvas = document.getElementById("hero-glow");
  if (canvas && canvas.getContext) {
    const ctx = canvas.getContext("2d");
    let t = 0;

    const resize = () => {
      canvas.width = Math.max(600, window.innerWidth);
      canvas.height = 520;
    };
    resize();
    window.addEventListener("resize", resize);

    const drawGlow = () => {
      const w = canvas.width;
      const h = canvas.height;
      ctx.clearRect(0, 0, w, h);

      const blobs = [
        {
          x: w * (0.28 + 0.05 * Math.sin(t * 0.4)),
          y: h * (0.28 + 0.04 * Math.cos(t * 0.35)),
          r: w * 0.34,
          color: "rgba(208, 147, 114, 0.30)",
        },
        {
          x: w * (0.72 + 0.05 * Math.cos(t * 0.32)),
          y: h * (0.32 + 0.05 * Math.sin(t * 0.38)),
          r: w * 0.38,
          color: "rgba(126, 179, 193, 0.34)",
        },
        {
          x: w * (0.50 + 0.04 * Math.sin(t * 0.25 + 1.4)),
          y: h * (0.18 + 0.04 * Math.cos(t * 0.28)),
          r: w * 0.30,
          color: "rgba(77, 151, 165, 0.24)",
        },
      ];

      blobs.forEach((b) => {
        const g = ctx.createRadialGradient(b.x, b.y, 10, b.x, b.y, b.r);
        g.addColorStop(0, b.color);
        g.addColorStop(1, "rgba(24, 24, 24, 0)");
        ctx.fillStyle = g;
        ctx.fillRect(0, 0, w, h);
      });

      t += 0.012;
      requestAnimationFrame(drawGlow);
    };
    drawGlow();
  }

  // =========================
  // 3. Toast & Clipboard Helper
  // =========================
  const toast = document.getElementById("toast");
  let toastTimer = null;

  const showToast = (msg) => {
    toast.textContent = msg;
    toast.classList.add("show");
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => toast.classList.remove("show"), 2000);
  };

  const copyText = async (text, label = "Copied to clipboard") => {
    try {
      await navigator.clipboard.writeText(text);
      showToast(label);
    } catch {
      showToast("Copy ready: " + text.slice(0, 42));
    }
  };

  // =========================
  // 4. Interactive Hero Workbench
  // =========================
  const WORKBENCH_SCENARIOS = [
    {
      id: "proxy",
      label: "Wake-on-Connect",
      category: "TCP Wire Proxy",
      module: "src/pgwire/",
      metric: "1 port · :5432",
      prompt: "Route any standard psql client to a hibernated branch with zero connection-string glue.",
      oldLine: "manual ssh + start VM + lookup ephemeral IP + update port per branch",
      newLine: "psql \"host=127.0.0.1 port=5432 user=postgres options='-c branch=feat-idx'\"",
      copyCmd: "psql \"host=127.0.0.1 port=5432 user=postgres password=postgres dbname=postgres options='-c branch=feat-idx'\"",
      explanation:
        "PgProxy inspects the initial StartupMessage, strips the branch option, coalesces concurrent clients onto a single Virtax wake call, and forwards raw TCP frames over pgvx-net.",
      svg: `<svg viewBox="0 0 420 180" fill="none">
        <rect x="12" y="24" width="98" height="44" rx="8" fill="#202020" stroke="#7eb3c1" stroke-opacity="0.5"/>
        <text x="61" y="44" text-anchor="middle" fill="#f5f5f4" font-family="IBM Plex Mono" font-size="10">psql client</text>
        <text x="61" y="58" text-anchor="middle" fill="#a3c9d2" font-family="IBM Plex Mono" font-size="8.5">branch=feat-idx</text>

        <rect x="12" y="106" width="98" height="44" rx="8" fill="#202020" stroke="#7eb3c1" stroke-opacity="0.35"/>
        <text x="61" y="126" text-anchor="middle" fill="#f5f5f4" font-family="IBM Plex Mono" font-size="10">app worker</text>
        <text x="61" y="140" text-anchor="middle" fill="#a3c9d2" font-family="IBM Plex Mono" font-size="8.5">user.feat-idx</text>

        <path d="M110 46 H148 L168 88" stroke="#7eb3c1" stroke-width="1.5"/>
        <path d="M110 128 H148 L168 88" stroke="#7eb3c1" stroke-width="1.5"/>

        <rect x="168" y="58" width="110" height="60" rx="10" fill="#262626" stroke="#7eb3c1" stroke-width="1.6"/>
        <text x="223" y="84" text-anchor="middle" fill="#f5f5f4" font-family="Space Grotesk" font-size="12">PgProxy</text>
        <text x="223" y="101" text-anchor="middle" fill="#74bd97" font-family="IBM Plex Mono" font-size="9">single-flight wake</text>

        <line x1="278" y1="88" x2="316" y2="88" stroke="#74bd97" stroke-width="1.8"/>
        <rect x="316" y="54" width="92" height="68" rx="10" fill="#1d2724" stroke="#74bd97"/>
        <text x="362" y="83" text-anchor="middle" fill="#f5f5f4" font-family="IBM Plex Mono" font-size="10">feat-idx</text>
        <text x="362" y="100" text-anchor="middle" fill="#74bd97" font-family="IBM Plex Mono" font-size="9">10.42.0.14</text>
      </svg>`,
    },
    {
      id: "fork",
      label: "Warm CoW Fork",
      category: "Snapshot Branching",
      module: "src/cluster/",
      metric: "RAM + CoW disk",
      prompt: "Fork an isolated Postgres 17 branch from a warm memory snapshot without cold-booting.",
      oldLine: "pg_dump / pg_restore or cold initdb with empty shared_buffers",
      newLine: "pgvx --api http://127.0.0.1:7432 branch fork feat-idx --from main",
      copyCmd: "pgvx --api http://127.0.0.1:7432 branch fork feat-idx --from main",
      explanation:
        "ClusterController captures or reuses a ready Virtax Point, clones its boot disk copy-on-write, boots the child microVM on pgvx-net, and cleans up inherited client sockets.",
      svg: `<svg viewBox="0 0 420 180" fill="none">
        <rect x="18" y="64" width="96" height="52" rx="9" fill="#202020" stroke="#7eb3c1"/>
        <text x="66" y="87" text-anchor="middle" fill="#f5f5f4" font-family="IBM Plex Mono" font-size="10.5">main VM</text>
        <text x="66" y="103" text-anchor="middle" fill="#a3c9d2" font-family="IBM Plex Mono" font-size="8.5">warm cache</text>

        <line x1="114" y1="90" x2="162" y2="90" stroke="#d09372" stroke-width="1.6"/>
        <circle cx="194" cy="90" r="30" fill="#262626" stroke="#d09372" stroke-width="1.6"/>
        <text x="194" y="87" text-anchor="middle" fill="#f5f5f4" font-family="Space Grotesk" font-size="11">Point</text>
        <text x="194" y="102" text-anchor="middle" fill="#e2b095" font-family="IBM Plex Mono" font-size="8.5">CoW RAM</text>

        <path d="M224 90 C260 90 264 44 298 44" stroke="#74bd97" stroke-width="1.6"/>
        <path d="M224 90 C260 90 264 136 298 136" stroke="#7eb3c1" stroke-width="1.6"/>

        <rect x="298" y="22" width="106" height="44" rx="8" fill="#1d2724" stroke="#74bd97"/>
        <text x="351" y="42" text-anchor="middle" fill="#f5f5f4" font-family="IBM Plex Mono" font-size="10">feat-idx</text>
        <text x="351" y="56" text-anchor="middle" fill="#74bd97" font-family="IBM Plex Mono" font-size="8.5">isolated VM</text>

        <rect x="298" y="114" width="106" height="44" rx="8" fill="#202020" stroke="#7eb3c1"/>
        <text x="351" y="134" text-anchor="middle" fill="#f5f5f4" font-family="IBM Plex Mono" font-size="10">pr-42-test</text>
        <text x="351" y="148" text-anchor="middle" fill="#a3c9d2" font-family="IBM Plex Mono" font-size="8.5">isolated VM</text>
      </svg>`,
    },
    {
      id: "lab",
      label: "Migration Lab",
      category: "Parallel DDL Testing",
      module: "src/lab/",
      metric: "EXPLAIN JSON",
      prompt: "Benchmark competing index migrations in parallel against the exact same 1M-row snapshot.",
      oldLine: "run one DDL on staging, wait, drop index, guess buffer impact",
      newLine: "pgvx lab run --source main --variant no_index='' --variant btree='...' --variant partial='...'",
      copyCmd: "pgvx --api http://127.0.0.1:7432 lab run --source main --variant no_index=\"\" --variant btree=\"CREATE INDEX idx_orders_status_cust ON orders (status, customer_id);\" --variant partial=\"CREATE INDEX idx_orders_pending_cust ON orders (customer_id) WHERE status = 'pending';\" --workload \"SELECT count(*) FROM orders WHERE status = 'pending'\"",
      explanation:
        "MigrationLab fans every variant onto its own warm fork of one Point, applies the DDL, executes your workload with EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON), and compares timings.",
      svg: `<svg viewBox="0 0 420 180" fill="none">
        <rect x="14" y="66" width="84" height="48" rx="8" fill="#202020" stroke="#d09372"/>
        <text x="56" y="88" text-anchor="middle" fill="#f5f5f4" font-family="IBM Plex Mono" font-size="10">Point P0</text>
        <text x="56" y="103" text-anchor="middle" fill="#e2b095" font-family="IBM Plex Mono" font-size="8.5">1M rows</text>

        <path d="M98 90 L144 34" stroke="#7eb3c1" stroke-width="1.4"/>
        <path d="M98 90 H144" stroke="#7eb3c1" stroke-width="1.4"/>
        <path d="M98 90 L144 146" stroke="#74bd97" stroke-width="1.6"/>

        <rect x="144" y="16" width="136" height="36" rx="7" fill="#202020" stroke="#d09372" stroke-opacity="0.6"/>
        <text x="212" y="38" text-anchor="middle" fill="#e2b095" font-family="IBM Plex Mono" font-size="9.5">no_index · Seq Scan</text>

        <rect x="144" y="72" width="136" height="36" rx="7" fill="#202020" stroke="#7eb3c1" stroke-opacity="0.7"/>
        <text x="212" y="94" text-anchor="middle" fill="#a3c9d2" font-family="IBM Plex Mono" font-size="9.5">btree · Index Scan</text>

        <rect x="144" y="128" width="136" height="36" rx="7" fill="#1d2724" stroke="#74bd97"/>
        <text x="212" y="150" text-anchor="middle" fill="#74bd97" font-family="IBM Plex Mono" font-size="9.5">partial · Winner</text>

        <path d="M280 34 L318 90" stroke="#7eb3c1" stroke-opacity="0.4"/>
        <path d="M280 90 H318" stroke="#7eb3c1" stroke-opacity="0.4"/>
        <path d="M280 146 L318 90" stroke="#74bd97" stroke-opacity="0.8"/>

        <rect x="318" y="64" width="88" height="52" rx="8" fill="#262626" stroke="#7eb3c1"/>
        <text x="362" y="87" text-anchor="middle" fill="#f5f5f4" font-family="Space Grotesk" font-size="11">Report</text>
        <text x="362" y="102" text-anchor="middle" fill="#7eb3c1" font-family="IBM Plex Mono" font-size="8.5">BUFFERS JSON</text>
      </svg>`,
    },
    {
      id: "resize",
      label: "Live Resize",
      category: "Zero-Downtime Scaling",
      module: "src/cluster/",
      metric: "0 restarts",
      prompt: "Scale vCPUs and RAM on a running Postgres microVM without dropping active sessions.",
      oldLine: "stop postgres -> change instance type -> restart -> cold cache",
      newLine: "pgvx --api http://127.0.0.1:7432 branch resize main --vcpus 4 --memory-mib 4096",
      copyCmd: "pgvx --api http://127.0.0.1:7432 branch resize main --vcpus 4 --memory-mib 4096",
      explanation:
        "Virtax resizes CPU and memory in place (128 MiB steps within max bounds), then pgvx applies ALTER SYSTEM updates and executes SELECT pg_reload_conf() over MachineHandle::exec.",
      svg: `<svg viewBox="0 0 420 180" fill="none">
        <rect x="20" y="54" width="112" height="72" rx="10" fill="#202020" stroke="#7eb3c1" stroke-opacity="0.55"/>
        <text x="76" y="82" text-anchor="middle" fill="#f5f5f4" font-family="IBM Plex Mono" font-size="10.5">2 vCPU</text>
        <text x="76" y="100" text-anchor="middle" fill="#a3c9d2" font-family="IBM Plex Mono" font-size="10">1024 MiB</text>

        <path d="M136 90 H218" stroke="#74bd97" stroke-width="2"/>
        <text x="177" y="76" text-anchor="middle" fill="#74bd97" font-family="IBM Plex Mono" font-size="9">Machine::resize</text>
        <text x="177" y="110" text-anchor="middle" fill="#a3c9d2" font-family="IBM Plex Mono" font-size="8.5">pg_reload_conf()</text>

        <rect x="224" y="34" width="174" height="112" rx="12" fill="#1d2724" stroke="#74bd97" stroke-width="1.6"/>
        <text x="311" y="76" text-anchor="middle" fill="#f5f5f4" font-family="IBM Plex Mono" font-size="13">4 vCPU · 4096 MiB</text>
        <text x="311" y="98" text-anchor="middle" fill="#74bd97" font-family="IBM Plex Mono" font-size="9.5">active sessions preserved</text>
        <text x="311" y="116" text-anchor="middle" fill="#a3c9d2" font-family="IBM Plex Mono" font-size="8.5">shared_buffers hot</text>
      </svg>`,
    },
    {
      id: "hibernate",
      label: "Idle Hibernate",
      category: "Serverless Scale-to-Zero",
      module: "src/cluster/",
      metric: "auto-reap",
      prompt: "Hibernate idle feature branches automatically and wake them on the next TCP packet.",
      oldLine: "leave idle staging Postgres instances burning RAM overnight",
      newLine: "pgvx --api http://127.0.0.1:7432 branch hibernate feat-idx",
      copyCmd: "pgvx --api http://127.0.0.1:7432 branch hibernate feat-idx",
      explanation:
        "When active connection count hits zero past idle_timeout_secs, the idle reaper invokes MachineHandle::hibernate — and PgProxy transparently wakes the VM on the next query.",
      svg: `<svg viewBox="0 0 420 180" fill="none">
        <rect x="20" y="64" width="96" height="52" rx="9" fill="#1d2724" stroke="#74bd97"/>
        <text x="68" y="87" text-anchor="middle" fill="#f5f5f4" font-family="IBM Plex Mono" font-size="10">Running</text>
        <text x="68" y="103" text-anchor="middle" fill="#74bd97" font-family="IBM Plex Mono" font-size="8.5">0 conns</text>

        <path d="M116 80 H164" stroke="#d09372" stroke-width="1.5"/>
        <text x="140" y="70" text-anchor="middle" fill="#e2b095" font-family="IBM Plex Mono" font-size="8">timeout</text>

        <rect x="164" y="60" width="108" height="60" rx="10" fill="#262626" stroke="#d09372"/>
        <text x="218" y="87" text-anchor="middle" fill="#f5f5f4" font-family="Space Grotesk" font-size="12">Hibernated</text>
        <text x="218" y="104" text-anchor="middle" fill="#e2b095" font-family="IBM Plex Mono" font-size="8.5">RAM snapshotted</text>

        <path d="M272 90 H314" stroke="#7eb3c1" stroke-width="1.6"/>
        <text x="293" y="79" text-anchor="middle" fill="#a3c9d2" font-family="IBM Plex Mono" font-size="8">TCP SYN</text>

        <rect x="314" y="64" width="90" height="52" rx="9" fill="#202020" stroke="#7eb3c1"/>
        <text x="359" y="87" text-anchor="middle" fill="#f5f5f4" font-family="IBM Plex Mono" font-size="10">Woken</text>
        <text x="359" y="103" text-anchor="middle" fill="#a3c9d2" font-family="IBM Plex Mono" font-size="8.5">ready</text>
      </svg>`,
    },
    {
      id: "rollback",
      label: "Point Rollback",
      category: "Instant Recovery",
      module: "src/cluster/",
      metric: "Point capture",
      prompt: "Capture a named pre-migration Point and roll back cleanly if a schema change misbehaves.",
      oldLine: "restore multi-GB basebackup + replay WAL segments manually",
      newLine: "pgvx --api http://127.0.0.1:7432 point capture --branch main pre-migration",
      copyCmd: "pgvx --api http://127.0.0.1:7432 point capture --branch main pre-migration",
      explanation:
        "Named Points persist in the SQLite WAL catalog alongside Virtax snapshot handles, enabling deterministic rollback or multi-branch fan-out from the exact same database state.",
      svg: `<svg viewBox="0 0 420 180" fill="none">
        <line x1="40" y1="92" x2="380" y2="92" stroke="rgba(126,179,193,0.35)" stroke-width="2"/>
        <circle cx="96" cy="92" r="11" fill="#262626" stroke="#74bd97" stroke-width="2"/>
        <text x="96" y="124" text-anchor="middle" fill="#74bd97" font-family="IBM Plex Mono" font-size="9">pre-migration</text>

        <circle cx="220" cy="92" r="8" fill="#202020" stroke="#d09372" stroke-width="1.6"/>
        <text x="220" y="124" text-anchor="middle" fill="#e2b095" font-family="IBM Plex Mono" font-size="9">bad DDL</text>

        <circle cx="332" cy="92" r="11" fill="#1d2724" stroke="#7eb3c1" stroke-width="2"/>
        <text x="332" y="124" text-anchor="middle" fill="#a3c9d2" font-family="IBM Plex Mono" font-size="9">rolled back</text>

        <path d="M220 80 C205 32 115 32 98 78" stroke="#d09372" stroke-width="1.6" stroke-dasharray="4 3"/>
        <path d="M106 82 C160 44 275 44 324 80" stroke="#7eb3c1" stroke-width="1.8"/>
        <text x="215" y="42" text-anchor="middle" fill="#f5f5f4" font-family="IBM Plex Mono" font-size="9">create_from_point</text>
      </svg>`,
    },
  ];

  const wbTabsEl = document.getElementById("workbenchTabs");
  const wbCategory = document.getElementById("wbCategory");
  const wbModule = document.getElementById("wbModule");
  const wbMetric = document.getElementById("wbMetric");
  const wbPrompt = document.getElementById("wbPrompt");
  const wbDiagram = document.getElementById("wbDiagram");
  const wbOld = document.getElementById("wbOld");
  const wbNew = document.getElementById("wbNew");
  const wbExplanation = document.getElementById("wbExplanation");
  const wbNextBtn = document.getElementById("wbNextBtn");
  const wbCopyBtn = document.getElementById("wbCopyBtn");
  const pauseCycleBtn = document.getElementById("pauseCycleBtn");
  const pauseIcon = document.getElementById("pauseIcon");
  const pauseLabel = document.getElementById("pauseLabel");

  let activeWbIndex = 0;
  let autoCycle = true;
  let cycleInterval = null;

  const renderWorkbench = (idx) => {
    activeWbIndex = (idx + WORKBENCH_SCENARIOS.length) % WORKBENCH_SCENARIOS.length;
    const item = WORKBENCH_SCENARIOS[activeWbIndex];

    wbCategory.textContent = item.category;
    wbModule.textContent = item.module;
    wbMetric.textContent = item.metric;
    wbPrompt.textContent = item.prompt;
    wbDiagram.innerHTML = item.svg;
    wbOld.textContent = "- " + item.oldLine;
    wbNew.textContent = "+ " + item.newLine;
    wbExplanation.textContent = item.explanation;

    wbTabsEl.querySelectorAll(".pill-tab").forEach((btn, i) => {
      btn.classList.toggle("active", i === activeWbIndex);
      btn.setAttribute("aria-selected", String(i === activeWbIndex));
    });
  };

  WORKBENCH_SCENARIOS.forEach((s, idx) => {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "pill-tab";
    btn.role = "tab";
    btn.textContent = s.label;
    btn.addEventListener("click", () => {
      renderWorkbench(idx);
      resetTimer();
    });
    wbTabsEl.appendChild(btn);
  });

  const resetTimer = () => {
    clearInterval(cycleInterval);
    if (autoCycle) {
      cycleInterval = setInterval(() => renderWorkbench(activeWbIndex + 1), 6500);
    }
  };

  pauseCycleBtn.addEventListener("click", () => {
    autoCycle = !autoCycle;
    pauseCycleBtn.setAttribute("aria-pressed", String(!autoCycle));
    pauseIcon.innerHTML = autoCycle ? "&#10074;&#10074;" : "&#9654;";
    pauseLabel.textContent = autoCycle ? "Pause" : "Resume";
    resetTimer();
  });

  wbNextBtn.addEventListener("click", () => {
    renderWorkbench(activeWbIndex + 1);
    resetTimer();
  });

  wbCopyBtn.addEventListener("click", () => {
    copyText(WORKBENCH_SCENARIOS[activeWbIndex].copyCmd, "Command copied");
  });

  renderWorkbench(0);
  resetTimer();

  // =========================
  // 5. Architecture Explorer
  // =========================
  const ARCH_MODULES = [
    {
      key: "pgwire",
      name: "Postgres Wire Proxy",
      path: "src/pgwire/",
      title: "src/pgwire/ — Wire-Level Branch Router",
      desc: "Bounds-checked parser for SSLRequest, CancelRequest, and StartupMessage. Extracts branches from user.<branch> or options (-c branch=<name>) with single-flight wake coalescing.",
    },
    {
      key: "cluster",
      name: "Cluster Controller",
      path: "src/cluster/",
      title: "src/cluster/ — Branch Lifecycle & Config",
      desc: "Orchestrates init, fork, point capture, rollback, hibernate, wake, bounded live resize, idle reaping, and postgresql.conf rendering.",
    },
    {
      key: "backend",
      name: "Virtax Live Adapter",
      path: "src/backend/live.rs",
      title: "src/backend/live.rs — Virtax v0.1.25 SDK",
      desc: "Builds OCI boot disks from postgres:17, creates bounded microVMs on pgvx-net, captures warm RAM Points, and runs MachineHandle::exec for pg_reload_conf and socket cleanup.",
    },
    {
      key: "lab",
      name: "Migration Lab",
      path: "src/lab/",
      title: "src/lab/ — Parallel DDL Experimentation",
      desc: "Fans competing DDL migrations out across warm forks of one Point and parses EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) metrics side by side.",
    },
    {
      key: "store",
      name: "Metadata Store",
      path: "src/store/",
      title: "src/store/ — WAL-Mode SQLite Catalog",
      desc: "Persists branches, named Points, and migration lab history locally, with startup reconciliation against live Virtax VM state.",
    },
    {
      key: "api",
      name: "Control API & CLI",
      path: "src/api/ · src/cli/",
      title: "src/api/ & src/cli/ — Axum HTTP + pgvx CLI",
      desc: "Exposes /health, /metrics (Prometheus), /v1/branches, /v1/points, and /v1/lab/run alongside the ergonomic pgvx command-line interface.",
    },
    {
      key: "bench",
      name: "Benchmark Suite",
      path: "src/bench/",
      title: "src/bench/ — 4-Track Lifecycle Benchmarks",
      desc: "Measures warm fork vs cold boot, 10-way concurrent fan-out (p50/p95), hibernate/wake latency, and live resize reload latency in Markdown or JSON.",
    },
  ];

  const archList = document.getElementById("archList");
  const archCaptionTitle = document.getElementById("archCaptionTitle");
  const archCaptionBody = document.getElementById("archCaptionBody");
  const archNodes = document.querySelectorAll(".arch-node");

  const selectArchModule = (key) => {
    const mod = ARCH_MODULES.find((m) => m.key === key) || ARCH_MODULES[0];
    archCaptionTitle.textContent = mod.title;
    archCaptionBody.textContent = mod.desc;

    archList.querySelectorAll(".stack-row").forEach((row) => {
      row.classList.toggle("active", row.dataset.key === mod.key);
    });

    const svgTarget = mod.key === "bench" ? "lab" : mod.key;
    archNodes.forEach((node) => {
      const rect = node.querySelector("rect");
      if (!rect) return;
      if (node.dataset.module === svgTarget) {
        rect.setAttribute("fill", "#2a3538");
        rect.setAttribute("stroke", "#7eb3c1");
        rect.setAttribute("stroke-width", "2");
        rect.setAttribute("stroke-opacity", "1");
      } else {
        rect.setAttribute("fill", "#202020");
        rect.setAttribute("stroke-width", "1.2");
        rect.setAttribute("stroke-opacity", "0.38");
      }
    });
  };

  ARCH_MODULES.forEach((mod) => {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "stack-row";
    btn.dataset.key = mod.key;
    btn.innerHTML = `<span class="stack-row-name">${mod.name}</span><span class="stack-row-path">${mod.path}</span>`;
    btn.addEventListener("click", () => selectArchModule(mod.key));
    btn.addEventListener("mouseenter", () => selectArchModule(mod.key));
    archList.appendChild(btn);
  });

  selectArchModule("pgwire");

  // =========================
  // 6. Interactive Rubric Comparison (Card 3)
  // =========================
  const RUBRIC_DATA = {
    pgvx: [
      { label: "Kernel & Memory Isolation", value: "Per-branch microVM", pct: 98, secondary: false },
      { label: "Fork Buffer Cache Warmth", value: "Warm RAM Point", pct: 92, secondary: false },
      { label: "Resize Availability", value: "0 restarts", pct: 96, secondary: false },
      { label: "Idle Resource Efficiency", value: "Auto-hibernate", pct: 90, secondary: false },
    ],
    traditional: [
      { label: "Kernel & Memory Isolation", value: "Shared Postgres", pct: 32, secondary: true },
      { label: "Fork Buffer Cache Warmth", value: "Cold restore", pct: 24, secondary: true },
      { label: "Resize Availability", value: "Instance restart", pct: 35, secondary: true },
      { label: "Idle Resource Efficiency", value: "Always-on RAM", pct: 28, secondary: true },
    ],
  };

  const rubricBars = document.getElementById("rubricBars");
  const rubricBtns = document.querySelectorAll(".rubric-btn");

  const renderRubric = (mode) => {
    rubricBars.innerHTML = RUBRIC_DATA[mode]
      .map(
        (r) => `
        <div>
          <div class="rubric-row-head">
            <span>${r.label}</span>
            <span>${r.value}</span>
          </div>
          <div class="rubric-track">
            <div class="rubric-fill ${r.secondary ? "secondary" : ""}" style="width:${r.pct}%"></div>
          </div>
        </div>`
      )
      .join("");
  };

  rubricBtns.forEach((btn) => {
    btn.addEventListener("click", () => {
      rubricBtns.forEach((b) => b.classList.remove("active"));
      btn.classList.add("active");
      renderRubric(btn.dataset.rubric);
    });
  });
  renderRubric("pgvx");

  // =========================
  // 7. Filterable CLI & API Reference Grid
  // =========================
  const COMMAND_CATALOG = {
    "Quick Start": [
      {
        title: "Run unit test suite",
        desc: "Verify wire parser, SQLite store, controller, and migration lab locally.",
        cmd: "cargo test",
        tag: "Mock mode",
      },
      {
        title: "Initialize local mock cluster",
        desc: "Boot an in-memory mock backend with zero Linux KVM dependencies.",
        cmd: "cargo run -- --mock init",
        tag: "CLI",
      },
      {
        title: "List active branches",
        desc: "Inspect branch state, private IP, and lifecycle status.",
        cmd: "cargo run -- --mock branch list",
        tag: "CLI",
      },
      {
        title: "Host preflight check",
        desc: "Verify kernel >= 6.17, /dev/kvm, systemd, glibc >= 2.34, and VIRTAX_API.",
        cmd: "./scripts/verify-host.sh",
        tag: "Linux KVM",
      },
      {
        title: "Build & start daemon",
        desc: "Launch the TCP proxy (:5432) and Axum control API (:7432).",
        cmd: "cargo build --release && ./target/release/pgvx daemon",
        tag: "Daemon",
      },
      {
        title: "Seed 1M-row demo dataset",
        desc: "Populate deterministic orders and events tables through the proxy.",
        cmd: "psql \"host=127.0.0.1 port=5432 user=postgres options='-c branch=main'\" -f scripts/demo-seed.sql",
        tag: "SQL",
      },
    ],
    Branching: [
      {
        title: "Fork a warm branch",
        desc: "Clone main from a warm RAM snapshot into an isolated microVM.",
        cmd: "pgvx --api http://127.0.0.1:7432 branch fork feat-idx --from main",
        tag: "CLI",
      },
      {
        title: "Connect via options routing",
        desc: "Target any branch on port 5432 using standard libpq options.",
        cmd: "psql \"host=127.0.0.1 port=5432 user=postgres options='-c branch=feat-idx'\"",
        tag: "pgwire",
      },
      {
        title: "Capture named Point",
        desc: "Snapshot branch state prior to running risky schema changes.",
        cmd: "pgvx --api http://127.0.0.1:7432 point capture --branch main pre-migration",
        tag: "Snapshot",
      },
      {
        title: "Live resize without restart",
        desc: "Scale vCPUs and memory in 128 MiB steps and reload Postgres config.",
        cmd: "pgvx --api http://127.0.0.1:7432 branch resize main --vcpus 4 --memory-mib 4096",
        tag: "Live",
      },
      {
        title: "Hibernate idle branch",
        desc: "Persist RAM state and free compute until the next client connects.",
        cmd: "pgvx --api http://127.0.0.1:7432 branch hibernate feat-idx",
        tag: "Scale-to-0",
      },
      {
        title: "Live Virtax integration tests",
        desc: "Execute end-to-end tests against a real Virtax control API.",
        cmd: "VIRTAX_LIVE_TEST=1 cargo test --test live_virtax_tests -- --ignored --nocapture",
        tag: "Tests",
      },
    ],
    "Migration Lab": [
      {
        title: "Run 3-way DDL lab",
        desc: "Compare baseline, composite btree, and partial index variants from one Point.",
        cmd: "pgvx --api http://127.0.0.1:7432 lab run --source main --variant no_index=\"\" --variant btree=\"CREATE INDEX ...\" --variant partial=\"CREATE INDEX ... WHERE status='pending'\" --workload \"SELECT ...\"",
        tag: "Lab",
      },
      {
        title: "10-way concurrent fan-out bench",
        desc: "Benchmark warm fork vs cold boot, p50/p95 fan-out, wake, and resize.",
        cmd: "pgvx bench --fanout 10",
        tag: "Bench",
      },
      {
        title: "Benchmark against 1M-row workload",
        desc: "Measure real query latency and shared buffer cache hit ratios.",
        cmd: "pgvx bench --fanout 10 --workload \"SELECT o.status, count(*), sum(o.amount_cents) FROM orders o JOIN events e ON e.order_id = o.id WHERE o.status = 'pending' GROUP BY o.status\"",
        tag: "Bench",
      },
      {
        title: "Machine-readable JSON bench",
        desc: "Export structured benchmark numbers for CI or hackathon reports.",
        cmd: "pgvx bench --fanout 10 --json",
        tag: "JSON",
      },
      {
        title: "Trigger lab via HTTP API",
        desc: "Invoke parallel DDL comparisons programmatically from CI pipelines.",
        cmd: "POST http://127.0.0.1:7432/v1/lab/run",
        tag: "HTTP",
      },
      {
        title: "Inspect Prometheus metrics",
        desc: "Scrape live branch, wake, and proxy counters in Prometheus format.",
        cmd: "curl http://127.0.0.1:7432/metrics",
        tag: "Metrics",
      },
    ],
    "HTTP API & Env": [
      {
        title: "Health endpoint",
        desc: "Check daemon readiness and backend connectivity.",
        cmd: "GET http://127.0.0.1:7432/health",
        tag: "HTTP",
      },
      {
        title: "Branches REST resource",
        desc: "Create, list, resize, hibernate, and wake Postgres branches.",
        cmd: "GET / POST http://127.0.0.1:7432/v1/branches",
        tag: "HTTP",
      },
      {
        title: "Points REST resource",
        desc: "Capture and list warm copy-on-write snapshot points.",
        cmd: "GET / POST http://127.0.0.1:7432/v1/points",
        tag: "HTTP",
      },
      {
        title: "Virtax control API vars",
        desc: "Required environment variables for live microVM provisioning.",
        cmd: "export VIRTAX_API=\"https://api.example.com\"\nexport VIRTAX_API_KEY=\"your-virtax-api-key\"",
        tag: "Env",
      },
      {
        title: "Proxy & API bind addresses",
        desc: "Customize Postgres proxy (:5432) and Axum control API (:7432).",
        cmd: "PGVX_LISTEN_ADDR=0.0.0.0:5432 PGVX_API_ADDR=127.0.0.1:7432",
        tag: "Env",
      },
      {
        title: "Storage, network & OCI image",
        desc: "Override SQLite path, Virtax eBPF network name, or Postgres image.",
        cmd: "PGVX_DB=pgvx.db PGVX_NETWORK=pgvx-net PGVX_IMAGE=docker.io/library/postgres:17",
        tag: "Env",
      },
    ],
  };

  const cmdFilterTabs = document.getElementById("cmdFilterTabs");
  const cmdGrid = document.getElementById("cmdGrid");
  const categories = Object.keys(COMMAND_CATALOG);

  const renderCommands = (category) => {
    cmdFilterTabs.querySelectorAll(".pill-tab").forEach((btn) => {
      const active = btn.dataset.cat === category;
      btn.classList.toggle("active", active);
      btn.setAttribute("aria-selected", String(active));
    });

    cmdGrid.innerHTML = COMMAND_CATALOG[category]
      .map(
        (item, idx) => `
        <article class="cmd-card">
          <h3>${item.title}</h3>
          <p>${item.desc}</p>
          <pre class="cmd-snippet">${item.cmd.replace(/</g, "&lt;").replace(/>/g, "&gt;")}</pre>
          <div class="cmd-card-footer">
            <span>${item.tag}</span>
            <button type="button" class="copy-mini-btn" data-cat="${category}" data-idx="${idx}">Copy</button>
          </div>
        </article>`
      )
      .join("");

    cmdGrid.querySelectorAll(".copy-mini-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        const entry = COMMAND_CATALOG[btn.dataset.cat][Number(btn.dataset.idx)];
        copyText(entry.cmd, "Copied: " + entry.title);
      });
    });
  };

  categories.forEach((cat) => {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "pill-tab";
    btn.role = "tab";
    btn.dataset.cat = cat;
    btn.textContent = cat;
    btn.addEventListener("click", () => renderCommands(cat));
    cmdFilterTabs.appendChild(btn);
  });
  renderCommands(categories[0]);

  // =========================
  // 8. FAQs Accordion
  // =========================
  const FAQS = [
    {
      q: "Can I run and test pgvx on macOS without a Linux KVM server?",
      a: "Yes. Pass <code>--mock</code> or set <code>PGVX_MOCK=1</code> to run the full CLI, TCP proxy, Axum HTTP API, SQLite store, and migration lab against the in-memory mock backend. Run <code>cargo test</code> or <code>cargo run -- --mock init</code> to try it immediately.",
    },
    {
      q: "How does PgProxy route standard Postgres clients to the right branch?",
      a: "<code>src/pgwire/</code> parses the initial Postgres <code>StartupMessage</code> and extracts the branch name from either <code>user.&lt;branch&gt;</code> or libpq <code>options='-c branch=&lt;name&gt;'</code>. It strips the branch selector, wakes the target microVM if hibernated (coalescing concurrent connections), and forwards TCP traffic over <code>pgvx-net</code>.",
    },
    {
      q: "What are the host prerequisites for live Virtax microVM mode?",
      a: "Live mode requires an <code>x86_64</code> or <code>aarch64</code> Linux host with kernel <code>&gt;= 6.17</code>, readable/writable <code>/dev/kvm</code>, <code>systemd</code> as PID 1, <code>glibc &gt;= 2.34</code>, Rust <code>1.100+</code>, and a reachable <code>VIRTAX_API</code> with <code>VIRTAX_API_KEY</code>. Run <code>./scripts/verify-host.sh</code> for a non-destructive preflight check.",
    },
    {
      q: "How does pgvx avoid stale connections after forking from a warm RAM snapshot?",
      a: "Immediately after booting a forked branch from a warm Virtax <code>Point</code>, <code>pgvx</code> runs <code>pg_terminate_backend</code> via <code>MachineHandle::exec</code> against inherited TCP client backends (<code>backend_type = 'client backend' AND pid &lt;&gt; pg_backend_pid() AND client_addr IS NOT NULL</code>) so child branches never inherit dead parent sockets.",
    },
    {
      q: "Does live resize restart PostgreSQL?",
      a: "No. Virtax resizes vCPUs and memory in place (in 128 MiB steps within <code>max_vcpus</code> and <code>max_memory_mib</code>), and <code>pgvx</code> applies <code>ALTER SYSTEM</code> updates followed by <code>SELECT pg_reload_conf();</code> without restarting Postgres or dropping connections.",
    },
  ];

  const faqList = document.getElementById("faqList");
  FAQS.forEach((item, i) => {
    const el = document.createElement("div");
    el.className = "faq-item" + (i === 0 ? " open" : "");
    el.innerHTML = `
      <button type="button" class="faq-trigger" aria-expanded="${i === 0}">
        <span>${item.q}</span>
        <span class="faq-plus" aria-hidden="true">+</span>
      </button>
      <div class="faq-answer">${item.a}</div>
    `;
    const trigger = el.querySelector(".faq-trigger");
    trigger.addEventListener("click", () => {
      const isOpen = el.classList.toggle("open");
      trigger.setAttribute("aria-expanded", String(isOpen));
    });
    faqList.appendChild(el);
  });

  // =========================
  // 9. Bottom Quickstart Copy Button
  // =========================
  const copyQuickstartBtn = document.getElementById("copyQuickstartBtn");
  copyQuickstartBtn.addEventListener("click", () => {
    copyText(
      "git clone https://github.com/BhigC/pgvx.git && cd pgvx && cargo test && cargo run -- --mock init",
      "Quickstart copied"
    );
  });
})();
