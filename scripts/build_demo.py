"""Builds the browser demo (docs/demo/index.html) from the real UI (src/ui.html).

The demo is the exact same page the binary serves, with its data source swapped
for docs/demo/data.json. Run after changing src/ui.html:

    python scripts/build_demo.py
"""
from pathlib import Path

root = Path(__file__).resolve().parent.parent
ui = (root / "src" / "ui.html").read_text()

adapter = """<script>
// Demo mode: serve sample runs from data.json, shifted so they look recent.
(() => {
  const data = fetch('data.json').then(r => r.json()).then(d => {
    // Newest run ~2 min ago, the rest spaced a few minutes apart.
    d.runs.runs.sort((a, b) => b.start_ns - a.start_ns).forEach((r, i) => {
      const shift = (Date.now() - 120_000 - i * 420_000) * 1e6 - r.start_ns;
      r.start_ns += shift;
      d.traces[r.trace_id].spans.forEach(s => { s.start_ns += shift; s.end_ns += shift; });
    });
    return d;
  });
  window.spanlakeApi = {
    runs: () => data.then(d => d.runs),
    run: id => data.then(d => d.traces[id] || Promise.reject(new Error('not found'))),
  };
})();
</script>
"""

banner = """<div class="demo-bar">
  <span><b>Live demo</b> with sample agent runs. Click any run.</span>
  <span class="demo-links"><a href="../">Home</a><a href="https://github.com/ashishjsharda/spanlake">GitHub</a><code>cargo install spanlake</code></span>
</div>
"""

bar_css = """<style>
.demo-bar{display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap;padding:8px 16px;
  background:linear-gradient(90deg,color-mix(in srgb,var(--llm) 18%,var(--panel)),color-mix(in srgb,var(--tool) 18%,var(--panel)));
  border-bottom:1px solid var(--line);font-size:13px}
.demo-links{display:flex;gap:14px;align-items:center;flex-wrap:wrap}
.demo-links a{color:var(--accent);text-decoration:none;font-weight:550}
.demo-links code{font:12px var(--mono);background:var(--panel);border:1px solid var(--line);border-radius:5px;padding:2px 7px}
</style>
"""

out = ui.replace("<title>spanlake</title>", "<title>spanlake live demo</title>", 1)
out = out.replace("</head>", bar_css + "</head>", 1)
out = out.replace("<body>\n", "<body>\n" + banner, 1)
out = out.replace("<script>\n// Data source.", adapter + "<script>\n// Data source.", 1)
assert out.count("window.spanlakeApi = {") == 1 and "demo-bar" in out, "ui.html layout changed; update build_demo.py"
(root / "docs" / "demo" / "index.html").write_text(out)
print("wrote docs/demo/index.html")
