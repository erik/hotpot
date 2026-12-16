const worker = new Worker("worker.js", { type: "module" });
const pending = new Map();
let nextId = 0;

worker.onmessage = ({ data: { id, res, err } }) => {
  const [resolve, reject] = pending.get(id);
  pending.delete(id);
  err ? reject(new Error(err)) : resolve(res);
};

const call = (op, arg, transfer = []) =>
  new Promise((resolve, reject) => {
    const id = nextId++;
    pending.set(id, [resolve, reject]);
    worker.postMessage({ id, op, arg }, transfer);
  });

const toJson = (queryString) =>
  JSON.stringify(Object.fromEntries(new URLSearchParams(queryString)));

Object.assign(backend, {
  tileUrl: "hotpot://tile",

  activityCount: (queryString) =>
    call("count", toJson(queryString)).then(
      (count) => new Response(String(count)),
      (err) => new Response(err.message, { status: 400 }),
    ),

  inspect: async (params, queryString, signal) => {
    const res = await call("inspect", { ...params, query: toJson(queryString) }).then(
      (json) => new Response(json),
      (err) => new Response(err.message, { status: 400 }),
    );
    signal.throwIfAborted();
    return res;
  },

  render: async (params, queryString) =>
    save(
      await call("render", { ...params, query: toJson(queryString) }),
      "image/png",
      "hotpot.png",
    ),

  upload: async (body) => {
    const file = body.get("file");
    const bytes = await file.arrayBuffer();
    return call("import", { name: file.name, bytes }, [bytes]).then(
      (status) => new Response(null, { status }),
      () => new Response(null, { status: 500 }),
    );
  },
});

maplibregl.addProtocol("hotpot", async ({ url }) => {
  const { pathname, search } = new URL(url);
  const [z, x, y] = pathname.slice(1).split("/");
  const png = await call("tile", { z: +z, x: +x, y, query: toJson(search) });
  return { data: png.buffer };
});

// The worker holds exclusive OPFS locks; release them so a reload (or a page
// restored from the back/forward cache) can reopen the database.
addEventListener("pagehide", () => worker.terminate());
addEventListener("pageshow", (ev) => ev.persisted && location.reload());

const [properties, presets] = await Promise.all([
  call("properties"),
  call("gradientPresets"),
]).catch((err) => {
  createModal(
    "Couldn't open the database",
    unsafeHTML`<div class="help-content">
      <p>Is Hotpot open in another tab? Close it and reload this page.</p>
      <p><code>${err.message.replace(/</g, "&lt;")}</code></p>
    </div>`,
  );
  throw err;
});

Object.assign(globalThis, {
  UPLOADS_ENABLED: true,
  RENDER_ENABLED: true,
  INSPECT_ENABLED: true,
  ACTIVITY_PROPERTIES: JSON.parse(properties),
  GRADIENT_PRESETS: JSON.parse(presets),
});

class DownloadButton {
  onAdd() {
    const { div, button } = livewire.html;

    return div(
      { class: "maplibregl-ctrl maplibregl-ctrl-group", onclick: download },
      button(
        { title: "Download database" },
        unsafeHTML`
        <svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" style="display: block; margin: auto">
          <path d="M12 4.5v11M7.5 11 12 15.5l4.5-4.5" />
          <path d="M5 19.5h14" />
        </svg>`,
      ),
    );
  }
}

function save(bytes, type, filename) {
  const a = document.createElement("a");
  a.href = URL.createObjectURL(new Blob([bytes], { type }));
  a.download = filename;
  a.click();
  URL.revokeObjectURL(a.href);
}

async function download() {
  save(await call("export"), "application/vnd.sqlite3", "hotpot.sqlite3");
}

function showWelcome() {
  createModal(
    "Welcome to Hotpot",
    unsafeHTML`<div class="help-content">
      <p>
        Hotpot turns your GPS activities into a heatmap. Everything runs in
        your browser: files are processed locally and never uploaded anywhere.
      </p>
      <p>
        <strong>Add activities</strong> with the upload button in the top
        right. GPX, FIT and TCX files are supported (optionally gzipped). For a
        Strava export, drop in the files from its <code>activities/</code>
        folder.
      </p>
      <p>
        <strong>Customize</strong> filters, colors and layers from the
        settings panel. The Help link there explains filter expressions.
      </p>
      <p>
        <strong>Your data</strong> is stored in this browser's private storage
        and stays until you clear site data. Use the download button to save
        the database as a SQLite file, which a self-hosted Hotpot server can
        open directly.
      </p>
    </div>`,
  );
  localStorage.setItem("welcome-seen", "1");
}

function showUploadHint() {
  const target = document.querySelector('button[title="Add activity files"]');
  const container = map.getContainer();
  const c = container.getBoundingClientRect();
  const b = target.getBoundingClientRect();

  const hint = livewire.html.div(
    { class: "upload-hint" },
    "Add activity files to build your heatmap",
  );
  hint.style.top = `${b.top - c.top + b.height / 2}px`;
  hint.style.right = `${c.right - b.left + 10}px`;
  container.append(hint);
  target.parentElement.classList.add("--hinted");

  const dismiss = () => {
    hint.remove();
    target.parentElement.classList.remove("--hinted");
  };
  map.once("movestart", dismiss);
  map.once("click", dismiss);
  target.addEventListener("click", dismiss, { once: true });
}

const app = document.createElement("script");
app.src = "static/app.js";
app.onload = async () => {
  map.addControl(new DownloadButton(), "top-right");
  if (!localStorage.getItem("welcome-seen")) showWelcome();
  if ((await call("count", "{}")) === 0) showUploadHint();
};
document.body.append(app);
