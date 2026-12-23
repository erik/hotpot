const worker = new Worker(new URL("worker.js", import.meta.url), { type: "module" });

const callWorker = (op, arg, transfer = []) =>
  new Promise((resolve, reject) => {
    const { port1, port2 } = new MessageChannel();
    port1.onmessage = ({ data: { res, err } }) =>
      err ? reject(err) : resolve(res);
    worker.postMessage({ op, arg }, [port2, ...transfer]);
  });

const wrapResponse = (promise) =>
  promise.then(
    (body) => new Response(body),
    (err) => new Response(err.message, { status: 400 }),
  );

// Swap main.js's fetch-based backend for the wasm worker.
Object.assign(backend, {
  tileUrl: "hotpot://tile",

  activityCount: (qs) => wrapResponse(callWorker("activityCount", qs)),

  inspect: async (qs, signal) => {
    const res = await wrapResponse(callWorker("inspectActivities", qs));
    signal.throwIfAborted();
    return res;
  },

  render: async (qs) =>
    saveFile(await callWorker("renderView", qs), "image/png", "hotpot.png"),

  upload: async (body) => {
    const file = body.get("file");
    const bytes = await file.arrayBuffer();
    return callWorker("importActivity", { name: file.name, bytes }, [
      bytes,
    ]).then(
      (status) => new Response(null, { status }),
      () => new Response(null, { status: 500 }),
    );
  },
});

// Serve backend.tileUrl (hotpot://tile/…) from the worker.
maplibregl.addProtocol("hotpot", async ({ url }) => {
  const { pathname, search } = new URL(url);
  const [z, x, y] = pathname.slice(1).split("/");
  const png = await callWorker("renderTile", {
    z: +z,
    x: +x,
    y,
    query: search.slice(1),
  });
  return { data: png.buffer };
});

// The worker holds exclusive OPFS locks; release them so a reload (or a page
// restored from the back/forward cache) can reopen the database.
addEventListener("pagehide", () => worker.terminate());
addEventListener("pageshow", (ev) => ev.persisted && location.reload());

let properties, presets;
try {
  [properties, presets] = await Promise.all([
    callWorker("activityProperties"),
    callWorker("gradientPresets"),
  ]);
} catch (err) {
  const { div, p, details, summary, code } = livewire.html;
  createModal(
    "Couldn't open the database",
    div({ class: "help-content" }, [
      p({}, "Hotpot can only run in one tab at a time. Close any other Hotpot tabs and reload."),
      p({}, "Private browsing windows aren't supported."),
      details({}, [summary({}, "Error details"), code({}, err.message)]),
    ]),
  );
  throw err;
}

Object.assign(globalThis, {
  UPLOADS_ENABLED: true,
  RENDER_ENABLED: true,
  INSPECT_ENABLED: true,
  ACTIVITY_PROPERTIES: JSON.parse(properties),
  GRADIENT_PRESETS: JSON.parse(presets),
});

class ExportDatabaseButton {
  onAdd() {
    const { div, button } = livewire.html;

    return div(
      {
        class: "maplibregl-ctrl maplibregl-ctrl-group",
        onclick: exportDatabase,
      },
      button(
        { title: "Export database" },
        unsafeHTML`
        <svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" style="display: block; margin: auto">
          <path d="M12 4.5v11M7.5 11 12 15.5l4.5-4.5" />
          <path d="M5 19.5h14" />
        </svg>`,
      ),
    );
  }
}

function saveFile(bytes, type, filename) {
  const a = document.createElement("a");
  a.href = URL.createObjectURL(new Blob([bytes], { type }));
  a.download = filename;
  a.click();
  URL.revokeObjectURL(a.href);
}

async function exportDatabase() {
  saveFile(
    await callWorker("exportDatabase"),
    "application/vnd.sqlite3",
    "hotpot.sqlite3",
  );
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
        and stays until you clear site data. Use the export button to save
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

const script = document.createElement("script");
script.src = "static/app.js";
script.onload = async () => {
  map.addControl(new ExportDatabaseButton(), "top-right");
  if (!localStorage.getItem("welcome-seen")) showWelcome();
  if ((await callWorker("activityCount", "")) === 0) showUploadHint();
};
document.body.append(script);
