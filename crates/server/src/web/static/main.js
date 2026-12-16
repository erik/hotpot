const backend = {
  tileUrl: "/tile",
  activityCount: (queryString) => fetch(`/api/activity-count?${queryString}`),
  inspect: (params, queryString, signal) =>
    fetch(`/api/activities/inspect?${encodeQueryString(params)}&${queryString}`, {
      signal,
    }),
  upload: (body, headers) => fetch("/upload", { method: "POST", body, headers }),
  render: (params, queryString) => {
    const url = `/render?${encodeQueryString(params)}&${queryString}`;
    // Mobile browsers may block the popup since pointerup isn't always a user gesture
    if (!window.open(url, "_blank")) {
      window.location.assign(url);
    }
  },
};

// Tiny no-dependency reactive state/DOM mutation
const livewire = (() => {
  let currentEffect = null;

  const createState = (props) => {
    const state = { ...props };
    const listeners = Object.create(null);
    const derivedProps = Object.entries(props)
      .filter(([k]) => k.startsWith("$"))
      .map(([key, fn]) => ({ key, fn, deps: null }));

    const runDerivedProps = (changedKey) => {
      const changed = new Set([changedKey]);
      for (const p of derivedProps) {
        if (p.deps && changed.isDisjointFrom(p.deps)) continue;
        p.deps = new Set();
        const prev = state[p.key];
        state[p.key] = p.fn(
          // Track keys that computed value reads so we know when to rerun it
          new Proxy(state, {
            get: (rawState, key) => (p.deps.add(key), rawState[key]),
          }),
        );
        if (prev !== state[p.key]) changed.add(p.key);
      }
    };
    const listenKey = (key, listener) => {
      const set = (listeners[key] ??= new Set()).add(listener);
      listener.listening?.add(set);
    };

    // Run all derived props once immediately
    runDerivedProps(null);

    let prevState = null;
    const notifyListeners = () => {
      const toNotify = new Set();
      for (const k in state) {
        if (prevState[k] !== state[k])
          listeners[k]?.forEach((fn) => toNotify.add(fn));
      }
      prevState = null;
      toNotify.forEach((fn) => fn());
    };

    return new Proxy(state, {
      set(rawState, key, value) {
        if (rawState[key] === value) return true;
        if (!prevState) {
          prevState = { ...rawState };
          // Batch all mutations in the same tick into one notification
          queueMicrotask(notifyListeners);
        }
        rawState[key] = value;
        runDerivedProps(key);
        return true;
      },

      get(rawState, key, proxy) {
        if (key === "listen") {
          return (keys, callback) => {
            const listener = () => callback(rawState);
            keys.forEach((k) => listenKey(k, listener));
            listener();
            return proxy;
          };
        }

        // If we're running inside an effect, add resolved key as a dep
        if (currentEffect) listenKey(key, currentEffect);
        return rawState[key];
      },
    });
  };

  // Run fn immediately and whenever the state it read changes
  const effect = (fn) => {
    const run = () => {
      run.listening.forEach((set) => set.delete(run));
      run.listening.clear();
      const prev = currentEffect;
      currentEffect = run;
      try {
        fn();
      } finally {
        currentEffect = prev;
      }
    };
    run.listening = new Set();
    run();
  };

  const toNodes = (children) =>
    [children].flat(Infinity).filter((ch) => ch != null);

  const assignAttr = (el, key, value) =>
    value == null
      ? el.removeAttribute(key)
      : key in el
        ? (el[key] = value)
        : el.setAttribute(key, value);

  // Once the node has been removed, skipping the update also drops its subscriptions
  function bindToNode(node, update) {
    let initial = true;
    effect(() => {
      if (!initial && !node.isConnected) return;
      initial = false;
      update();
    });
  }

  const html = new Proxy(
    {},
    {
      get:
        (_, tag) =>
        (attrs, children = []) => {
          const node = document.createElement(tag);
          typeof children === "function"
            ? bindToNode(node, () =>
                node.replaceChildren(...toNodes(children())),
              )
            : node.append(...toNodes(children));

          for (const [k, v] of Object.entries(attrs)) {
            typeof v === "function" && !k.startsWith("on")
              ? bindToNode(node, () => assignAttr(node, k, v()))
              : assignAttr(node, k, v);
          }
          return node;
        },
    },
  );

  return { state: createState, html, effect };
})();

const debounce = (fn, timeoutMs = 500) => {
  let id;
  return (...args) => {
    if (id) window.clearTimeout(id);
    id = window.setTimeout(() => fn(...args), timeoutMs);
  };
};

// {a: "foo", b: null, c: " "} => "a=foo&c=%20"
function encodeQueryString(obj) {
  return Object.entries(obj)
    .filter(([_k, v]) => v != null && v !== "")
    .map((kv) => kv.map(encodeURIComponent))
    .map(([k, v]) => `${k}=${v}`)
    .join("&");
}

async function readDirectory(dir) {
  const reader = dir.createReader();
  const entries = [];
  // readEntries yields results in batches until an empty one
  while (true) {
    const batch = await new Promise((resolve) =>
      reader.readEntries(
        (b) => resolve(b),
        () => resolve([]),
      ),
    );
    if (!batch.length) return entries;
    entries.push(...batch);
  }
}

// Unreadable entries are skipped rather than failing the whole drop.
async function droppedFiles(items, uploader) {
  let queue = [...items]
    .map((i) => i.webkitGetAsEntry()) // cross-browser despite the name
    .filter((it) => !!it);

  while (queue.length > 0) {
    const entry = queue.pop();
    if (entry.isDirectory) {
      queue = queue.concat(await readDirectory(entry));
    } else if (/\.(gpx|fit|tcx)(\.gz)?$/i.test(entry.name)) {
      await new Promise((resolve) =>
        entry.file(
          (f) => {
            uploader.enqueue(f);
            resolve();
          },
          () => resolve(),
        ),
      );
    }
  }
}

function createUploadModal() {
  const { div, form, input, label, p, code } = livewire.html;

  const state = livewire.state({
    progress: null,
    uploading: false,
    highlight: false,
  });

  const uploader = new FileUploader({
    onProgress({ fileName, success, message, progress }) {
      state.uploading = true;
      state.progress = progress;
      resultContainer.prepend(
        div({ class: `__row ${success ? "--success" : "--error"}` }, [
          div({ class: "__file", title: fileName }, fileName),
          message,
        ]),
      );
    },

    onComplete() {
      state.uploading = false;
      window.dispatchEvent(new Event("hotpot:uploaded"));
    },
  });

  // dragenter/dragleave also fire when crossing child elements, so track
  // nesting depth rather than toggling on each event
  let dragDepth = 0;
  const dragHandler = (ev) => {
    ev.preventDefault();
    ev.stopPropagation();

    if (ev.type === "dragenter") dragDepth++;
    else if (ev.type === "dragleave") dragDepth--;
    else if (ev.type !== "dragover") dragDepth = 0;
    state.highlight = dragDepth > 0;

    if (ev.type === "drop") {
      droppedFiles(ev.dataTransfer.items, uploader);
    }
  };

  const uploadForm = form(
    {
      class: () => (state.highlight ? "__target --highlight" : "__target"),
      ondrop: dragHandler,
      onsubmit: dragHandler,
      ondragenter: dragHandler,
      ondragover: dragHandler,
      ondragleave: dragHandler,
    },
    [
      input({
        id: "__file-input",
        type: "file",
        multiple: true,
        style: "display: none",
        onchange: (ev) => uploader.enqueueAll(ev.target.files),
      }),
      label({ for: "__file-input" }, [
        div({
          class: "__progress",
          style: () =>
            state.progress == null
              ? null
              : `opacity: ${state.uploading ? 1 : 0}; width: ${state.progress}%`,
        }),
        p({}, [
          "Drop ",
          code({}, ".gpx"),
          ", ",
          code({}, ".tcx"),
          ", and ",
          code({}, ".fit"),
          " files here",
        ]),
      ]),
    ],
  );

  const resultContainer = div({ class: "__results" });

  createModal(
    "Add Files",
    div({ class: "drop-area" }, [uploadForm, resultContainer]),
  );
}

class FileUploader {
  constructor(hooks) {
    this.queue = [];
    this.token = window.localStorage.getItem("api-token");
    this.onProgress = hooks.onProgress || (() => {});
    this.onComplete = hooks.onComplete || (() => {});
  }

  updateAPIToken() {
    this.token = window.prompt("Enter API token to continue uploading") || "";
    window.localStorage.setItem("api-token", this.token);
    return this.token !== "";
  }

  enqueueAll(fileList) {
    [...fileList].forEach((f) => this.enqueue(f));
  }

  enqueue(file) {
    this.queue.push(file);
    // Start consuming after the current batch of enqueues, unless already running
    this.consuming ??= Promise.resolve()
      .then(() => this._consumeQueue())
      .finally(() => (this.consuming = null));
  }

  async _consumeQueue() {
    let numProcessed = 0;

    while (this.queue.length !== 0) {
      const file = this.queue.pop();
      const { success, message } = await this._uploadFile(file);
      numProcessed++;

      this.onProgress({
        success,
        message,
        progress: (numProcessed / (numProcessed + this.queue.length)) * 100,
        fileName: file.name,
      });
    }

    this.onComplete();
  }

  static STATUS_TO_ERROR_MESSAGE = {
    400: "bad HTTP request (bug?)",
    401: "bad upload token",
    404: "uploads not enabled",
    413: "file is too large",
    415: "unsupported media type",
    422: "failed to read activity data",
  };

  async _uploadFile(file) {
    let res;
    try {
      const formData = new FormData();
      formData.append("file", file);
      res = await backend.upload(formData, {
        Authorization: `Bearer ${this.token}`,
      });
    } catch (err) {
      // NOTE: Can be triggered by backend returning an error before consuming
      // the entire request body (as in the case of invalid file type)
      // https://github.com/hyperium/hyper/issues/2384
      console.error("Network error", err);
      return { success: false, message: err.toString() };
    }

    if (res.status === 200) {
      return { success: true, message: null };
    } else if (res.status === 401) {
      // Unauthorized -- retriable if user updates the token
      if (this.updateAPIToken()) {
        this.enqueue(file);
      } else {
        this.queue = [];
      }
    }

    return {
      success: false,
      message:
        FileUploader.STATUS_TO_ERROR_MESSAGE[res.status] ||
        "(bug) bad server response",
    };
  }
}

function createModal(header, body) {
  const { dialog, div, button } = livewire.html;

  // backdrop click or Escape closes; close event cleans up
  const node = dialog(
    {
      class: "modal",
      onclick: (ev) => {
        if (ev.target === node) node.close();
      },
      onclose: () => node.remove(),
    },
    [
      div({ class: "__panel" }, [
        div({ class: "__header" }, header),
        div({ class: "__body" }, body),
        div({ class: "__footer" }, [
          button({ class: "__button", onclick: () => node.close() }, "Close"),
        ]),
      ]),
    ],
  );

  document.body.append(node);
  node.showModal();
}

class ExportButton {
  constructor(queryString) {
    this.queryString = queryString;
    this.selection = livewire.state({ hintVisible: false });
  }

  onAdd(map) {
    const { div, span, button } = livewire.html;

    map.getContainer().append(
      div(
        {
          class: "select-hint",
          role: "status",
          hidden: () => !this.selection.hintVisible,
        },
        [
          span({}, "Drag on the map to select an area to render"),
          button({ type: "button", onclick: () => this.cancel() }, "Cancel"),
        ],
      ),
    );

    this.button = button(
      {
        title: "Export image",
        onclick: () => (this.cancel ? this.cancel() : this.onClick(map)),
      },
      unsafeHTML`
        <svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" style="display: block; margin: auto">
          <path d="M4 8.5A1.5 1.5 0 0 1 5.5 7h2.3l1.5-2h5.4l1.5 2h2.3A1.5 1.5 0 0 1 20 8.5v9a1.5 1.5 0 0 1-1.5 1.5h-13A1.5 1.5 0 0 1 4 17.5z" />
          <circle cx="12" cy="13" r="3.25" />
        </svg>`,
    );

    return div(
      {
        class: "maplibregl-ctrl maplibregl-ctrl-group",
        oncontextmenu: (ev) => ev.preventDefault(),
      },
      this.button,
    );
  }

  setDisabled(disabled) {
    this.cancel?.();
    this.button.disabled = disabled;
    this.button.title = disabled
      ? "Export is unavailable with multiple layers"
      : "Export image";
  }

  onClick(map) {
    const canvas = map.getCanvas();
    const container = map.getCanvasContainer();
    const original = {
      cursor: canvas.style.cursor,
      touchAction: canvas.style.touchAction,
    };

    map.dragPan.disable();
    map.touchZoomRotate.disable();
    canvas.style.cursor = "crosshair";
    canvas.style.touchAction = "none";

    this.selection.hintVisible = true;

    const listeners = new AbortController();
    const { signal } = listeners;

    document.addEventListener(
      "keydown",
      (ev) => {
        if (ev.key === "Escape") cleanup();
      },
      { signal },
    );

    const toPoint = (ev) => {
      const rect = container.getBoundingClientRect();
      return new maplibregl.Point(
        ev.clientX - rect.left,
        ev.clientY - rect.top,
      );
    };

    const geojson = {
      type: "FeatureCollection",
      features: [
        { type: "Feature", geometry: { type: "Polygon", coordinates: [] } },
      ],
    };

    let start = null;

    const down = (ev) => {
      if (start || (ev.pointerType === "mouse" && ev.button !== 0)) return;
      ev.preventDefault();
      ev.stopPropagation();
      container.setPointerCapture(ev.pointerId);

      const point = toPoint(ev);
      start = { pointerId: ev.pointerId, point, lngLat: map.unproject(point) };
      this.selection.hintVisible = false;

      map.addSource("bbox", { type: "geojson", data: geojson }).addLayer({
        id: "bbox",
        source: "bbox",
        type: "fill",
        paint: {
          "fill-outline-color": "white",
          "fill-color": "#00000099",
        },
      });
    };

    const move = (ev) => {
      if (!start || ev.pointerId !== start.pointerId) return;
      ev.preventDefault();
      const bounds = new maplibregl.LngLatBounds(
        start.lngLat,
        map.unproject(toPoint(ev)),
      );
      geojson.features[0].geometry.coordinates = [
        [
          bounds.getNorthEast().toArray(),
          bounds.getNorthWest().toArray(),
          bounds.getSouthWest().toArray(),
          bounds.getSouthEast().toArray(),
          bounds.getNorthEast().toArray(),
        ],
      ];
      map.getSource("bbox")?.setData(geojson);
    };

    const removeBox = () => {
      if (map.getLayer("bbox")) map.removeLayer("bbox");
      if (map.getSource("bbox")) map.removeSource("bbox");
      geojson.features[0].geometry.coordinates = [];
    };

    const cleanup = () => {
      removeBox();
      this.selection.hintVisible = false;
      listeners.abort();
      this.cancel = null;
      map.dragPan.enable();
      map.touchZoomRotate.enable();
      canvas.style.cursor = original.cursor;
      canvas.style.touchAction = original.touchAction;
    };

    const up = (ev) => {
      if (!start || ev.pointerId !== start.pointerId) return;
      ev.preventDefault();
      const endPoint = toPoint(ev);
      const end = map.unproject(endPoint);
      const dx = Math.abs(endPoint.x - start.point.x);
      const dy = Math.abs(endPoint.y - start.point.y);

      if (dx < 5 || dy < 5) {
        removeBox();
        start = null;
        this.selection.hintVisible = true;
        return;
      }

      cleanup();

      const aspectRatio = dy / dx;

      // west, south, east, north
      const bbox = [
        Math.min(start.lngLat.lng, end.lng),
        Math.min(start.lngLat.lat, end.lat),
        Math.max(start.lngLat.lng, end.lng),
        Math.max(start.lngLat.lat, end.lat),
      ].join(",");

      // Ensure the largest side doesn't exceed limits
      const [width, height] =
        aspectRatio <= 1
          ? [2000, Math.round(aspectRatio * 2000)]
          : [Math.round(2000 / aspectRatio), 2000];

      backend.render({ bounds: bbox, width, height }, this.queryString());
    };

    const capture = { capture: true, signal };
    container.addEventListener("pointerdown", down, capture);
    container.addEventListener("pointermove", move, capture);
    container.addEventListener("pointerup", up, capture);
    container.addEventListener("pointercancel", cleanup, capture);
    this.cancel = cleanup;
  }
}

const EMPTY_COLLECTION = { type: "FeatureCollection", features: [] };

const DATE_FORMAT = new Intl.DateTimeFormat(undefined, { dateStyle: "medium" });
const NUMBER_FORMAT = new Intl.NumberFormat(undefined, {
  maximumFractionDigits: 1,
});

function activityStats(props) {
  const num = (v, unit) => `${NUMBER_FORMAT.format(v)} ${unit}`;
  return [
    ["Distance", props.total_distance, (v) => num(v, "km")],
    [
      "Elevation gain",
      props.elevation_gain,
      (v) => `+${num(Math.round(v), "m")}`,
    ],
  ]
    .filter(([_label, value]) => value != null)
    .map(([label, value, fmt]) => [label, fmt(value)]);
}

class ActivityInspector {
  constructor(map, getQueryString) {
    this.map = map;
    this.getQueryString = getQueryString;
    this.data = EMPTY_COLLECTION;
    this.popup = null;
    this.highlight = livewire.state({
      hovered: null,
      selected: null,
      $activeId: ({ hovered, selected }) => hovered ?? selected,
    });
    this.request = null;

    map.on("click", (ev) => this.inspect(ev.lngLat, ev.point));
    this.highlight.listen(["$activeId"], () => this.updateHighlight());
    livewire.effect(() => {
      getQueryString();
      this.clear();
    });
  }

  addLayers() {
    for (const id of ["selection-highlight", "selection"]) {
      if (this.map.getLayer(id)) {
        this.map.removeLayer(id);
      }
    }

    if (this.map.getSource("selection")) {
      this.map.removeSource("selection");
    }

    const layout = { "line-cap": "round", "line-join": "round" };

    this.map
      .addSource("selection", { type: "geojson", data: this.data })
      .addLayer({
        id: "selection",
        type: "line",
        source: "selection",
        layout,
        paint: { "line-color": "#6b8fff", "line-width": 3 },
      })
      .addLayer({
        id: "selection-highlight",
        type: "line",
        source: "selection",
        layout,
        paint: { "line-color": "#6b8fff", "line-width": 3 },
      });

    this.updateHighlight();
  }

  setData(data) {
    this.data = data;
    this.highlight.hovered = null;
    this.highlight.selected = null;
    this.map.getSource("selection")?.setData(data);
  }

  updateHighlight() {
    const activeId = this.highlight.$activeId;

    if (this.map.style && this.map.getLayer("selection-highlight")) {
      this.map.setFilter("selection-highlight", ["==", ["id"], activeId ?? -1]);
      this.map.setPaintProperty(
        "selection",
        "line-color",
        activeId == null ? "#6b8fff" : "#5f636b",
      );
      this.map.setPaintProperty(
        "selection",
        "line-width",
        activeId == null ? 3 : 1.5,
      );
    }
  }

  clear() {
    this.request?.abort();
    this.popup?.remove();
  }

  async inspect(lngLat, point) {
    this.clear();
    const layerQueryString = this.getQueryString();
    if (layerQueryString == null) return;
    const request = new AbortController();
    this.request = request;

    const canvasStyle = this.map.getCanvas().style;
    canvasStyle.cursor = "progress";

    const params = {
      lng: lngLat.lng,
      lat: lngLat.lat,

      // Add pixel buffer to click point so we can convert to meters
      // consistently
      radius: lngLat.distanceTo(this.map.unproject([point.x + 8, point.y])),
      zoom: Math.ceil(this.map.getZoom()),
    };

    let data = EMPTY_COLLECTION;
    try {
      const res = await backend.inspect(
        params,
        layerQueryString,
        request.signal,
      );

      if (!res.ok) {
        throw new Error(await res.text());
      }

      data = await res.json();
    } catch (err) {
      if (request.signal.aborted) {
        return;
      }

      console.error("Activity lookup failed", err);
    } finally {
      if (this.request === request) {
        canvasStyle.cursor = "";
      }
    }

    if (data.features.length === 0) return;

    this.setData(data);

    const list = this.renderList(data.features);
    this.popup = new maplibregl.Popup({
      className: "activity-popup",
      closeButton: false,
      maxWidth: "none",
    })
      .setLngLat(lngLat)
      .setDOMContent(list)
      .addTo(this.map);
    this.popup.on("close", () => {
      this.popup = null;
      this.setData(EMPTY_COLLECTION);
    });
  }

  renderList(features) {
    const { div, span } = livewire.html;

    return div(
      { class: "__list" },
      features.map((feature) => {
        const { title, start_time } = feature.properties;
        const name = title || "Untitled Activity";
        const stats = activityStats(feature.properties);

        return div(
          {
            class: () =>
              this.highlight.$activeId === feature.id
                ? "__row --active"
                : "__row",
            onmouseenter: () => {
              this.highlight.hovered = feature.id;
            },
            onmouseleave: () => {
              this.highlight.hovered = null;
            },
            onclick: () => {
              if (this.highlight.selected === feature.id) {
                this.highlight.selected = null;
              } else {
                this.highlight.selected = feature.id;
                this.zoomTo(feature);
              }
            },
          },
          [
            div({ class: "__summary" }, [
              div({ class: "__title", title: name }, name),
              div(
                { class: "__date" },
                start_time && DATE_FORMAT.format(new Date(start_time)),
              ),
            ]),
            stats.length > 0
              ? div(
                  { class: "__stats" },
                  stats.map(([label, value]) => span({ title: label }, value)),
                )
              : null,
          ],
        );
      }),
    );
  }

  zoomTo(feature) {
    const bounds = new maplibregl.LngLatBounds();
    feature.geometry.coordinates.flat().forEach((pt) => bounds.extend(pt));

    if (!bounds.isEmpty()) {
      this.map.fitBounds(bounds, { padding: 64 });
    }
  }
}

class UploadButton {
  onAdd(_map) {
    const { div, button } = livewire.html;

    return div(
      {
        class: "maplibregl-ctrl maplibregl-ctrl-group",
        oncontextmenu: (ev) => ev.preventDefault(),
        onclick: () => createUploadModal(),
      },
      button(
        { title: "Add activity files" },
        unsafeHTML`
        <svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" style="display: block; margin: auto">
          <path d="M14 3.5H7A1.5 1.5 0 0 0 5.5 5v14A1.5 1.5 0 0 0 7 20.5h10a1.5 1.5 0 0 0 1.5-1.5V8z" />
          <path d="M14 3.5V7a1 1 0 0 0 1 1h3.5" />
          <path d="M12 17.5v-7M9.25 13.25 12 10.5l2.75 2.75" />
        </svg>`,
      ),
    );
  }
}

function createPropertyModal(props) {
  const { div, span, input } = livewire.html;

  const fmt = new Intl.NumberFormat();

  // null = alphabetical by key; "desc" / "asc" = by count
  const table = livewire.state({ order: null, query: "" });

  const search = input({
    class: "__search",
    type: "search",
    placeholder: "Search properties",
    oninput: (ev) => {
      table.query = ev.target.value.trim().toLowerCase();
    },
  });

  const renderRows = () => {
    const { order, query } = table;
    const sorted = Object.entries(props)
      .filter(([key]) => key.toLowerCase().includes(query))
      .sort((a, b) =>
        order === "asc"
          ? a[1].count - b[1].count
          : order === "desc"
            ? b[1].count - a[1].count
            : a[0].localeCompare(b[0]),
      );

    return sorted.map(([key, { count, types }]) =>
      div({ class: "__row" }, [
        div({ class: "__prop", title: key }, key),
        div(
          { class: "__types" },
          types.map((t) => div({ class: "__type" }, t)),
        ),
        div({ class: "__count" }, fmt.format(count)),
      ]),
    );
  };

  createModal(
    div({ class: "property-modal-header" }, [
      span({}, "Filterable Properties"),
      search,
    ]),
    div({ class: "property-table" }, [
      div({ class: "__header __row" }, [
        div({}, "Key"),
        div({}, "Types"),
        div(
          {
            class: "__sort",
            onclick: () => {
              const { order } = table;
              table.order =
                order === null ? "desc" : order === "desc" ? "asc" : null;
            },
          },
          [
            "Activities",
            span({ class: "__sort-arrow" }, () =>
              table.order === "desc" ? "↓" : table.order === "asc" ? "↑" : null,
            ),
          ],
        ),
      ]),
      div({ class: "__body" }, renderRows),
    ]),
  );
  search.focus();
}

// No string escape, make sure it's trusted
function unsafeHTML(strings, ...values) {
  const htmlString = strings.reduce(
    (acc, str, i) => acc + str + (values[i] ?? ""),
    "",
  );
  const template = document.createElement("template");
  template.innerHTML = htmlString;
  return template.content;
}

function createHelpModal() {
  const { div, span, button } = livewire.html;

  const tabs = [
    { label: "Filters", content: filterHelpContent() },
    { label: "Gradients", content: gradientHelpContent() },
    { label: "Basemaps", content: basemapHelpContent() },
  ];

  const help = livewire.state({ activeTab: 0 });
  const activeClass = (base, i) => () =>
    help.activeTab === i ? `${base} --active` : base;

  createModal(
    div({ class: "help-modal-header" }, [
      span({ class: "__title" }, "Help"),
      div(
        { class: "help-tab-bar" },
        tabs.map(({ label }, i) =>
          button(
            {
              class: activeClass("help-tab-btn tab", i),
              onclick: () => {
                help.activeTab = i;
              },
            },
            label,
          ),
        ),
      ),
    ]),
    div(
      { class: "help-panels" },
      tabs.map(({ content }, i) =>
        div({ class: activeClass("help-tab-panel", i) }, content),
      ),
    ),
  );
}

function filterHelpContent() {
  return unsafeHTML`<div class="help-content">
    <p>
      Choose which activities are included in the heatmap by providing a filter.
      Aside from the built in presets ("Last Year", "Running", etc.), there's a
      simple expression language which can match against any metadata imported
      or computed from your activity data.
    </p>

    <p>
      These could be used to generate different visualizations for cycling vs
      running, exclude commutes, filter by gear, elevation, etc.
    </p>

    <div class="__heading">Filter Syntax</div>
    <ul>
      <li>
        <code>=</code>
        <code>!=</code>
        <code>&lt;</code>
        <code>&lt;=</code>
        <code>&gt;</code>
        <code>&gt;=</code>                    — supported comparisons</li>
      <li><code>key in [a, "b c"]</code>      — match multiple string values</li>
      <li><code>key like "pattern%"</code>    — match a pattern, <code>%</code> is a wildcard</li>
      <li><code>has? "key with spaces"</code> — check if a property exists</li>
    </ul>

    <div class="__heading">Computed Properties</div>
    <ul class="__properties">
      <li><code>average_speed</code>  — average moving speed (km/h)</li>
      <li><code>elapsed_time</code>   — total activity time including pauses (seconds)</li>
      <li><code>elevation_gain</code> — total ascent (meters)</li>
      <li><code>elevation_loss</code> — total descent (meters)</li>
      <li><code>max_elevation</code>  — highest elevation (meters)</li>
      <li><code>max_speed</code>      — fastest instantaneous speed (km/h)</li>
      <li><code>min_elevation</code>  — lowest elevation (meters)</li>
      <li><code>moving_time</code>    — time spent moving (seconds)</li>
      <li><code>total_distance</code> — total distance (km)</li>
    </ul>

    <div class="__heading">Examples</div>
    <div class="__examples">
      <div class="__example">
        <code>elevation_gain > 1000</code>
        <div class="__desc">basic comparison</div>
      </div>
      <div class="__example">
        <code>"Average Temperature" < 5</code>
        <div class="__desc">keys with spaces need quotes</div>
      </div>
      <div class="__example">
        <code>activity_type in [ride, "gravel ride"]</code>
        <div class="__desc">match one of multiple values</div>
      </div>
      <div class="__example">
        <code>name like "Morning%"</code>
        <div class="__desc">wildcard pattern</div>
      </div>
      <div class="__example">
        <code>has? heart_rate</code>
        <div class="__desc">property exists</div>
      </div>
      <div class="__example">
        <code>elapsed_time < 3600 && elevation_gain > 300</code>
        <div class="__desc">combine with &&</div>
      </div>
      <div class="__example">
        <code>!(activity_type in [walk, hike])</code>
        <div class="__desc">negation</div>
      </div>
      <div class="__example">
        <code>elevation_gain > 1000 || (moving_speed > 30 && commute = true)</code>
        <div class="__desc">grouping</div>
      </div>
    </div>
  </div>`;
}

function gradientHelpContent() {
  return unsafeHTML`<div class="help-content">
    <p>
      The gradient controls the color palette used on the heatmap. It's a simple
      mapping of how many times a given tile pixel was visited at each zoom
      level to a color.
    </p>

    <p>
      Colors are given as one of <code>RGB</code>, <code>RRGGBB</code>, or
      <code>RRGGBBAA</code>. When an alpha value is not given, it's assumed to
      be fully opaque.
    </p>

    <p>
      The threshold can be as high as 255, but generally the full range won't be
      needed. At higher zoom levels, unless you ride the same route every single
      day for multiple years, generally the visit count will be relatively low.
    </p>

    <div class="__heading">Examples</div>
    <div class="__examples">
      <div class="__example">
        <code>1:FF0000;255:FFFFFF</code>
        <div class="__swatch" style="background-image: linear-gradient(in oklab to right, rgb(255 0 0), white)"></div>
      </div>
      <div class="__example">
        <code>1:000;10:fff</code>
        <div class="__swatch" style="background-image: linear-gradient(in oklab to right, black, white)"></div>
      </div>
      <div class="__example">
        <code>1:0d0221;10:7b2d8b;50:f7644a</code>
        <div class="__swatch" style="background-image: linear-gradient(in oklab to right, rgb(13 2 33), rgb(123 45 139) 18%, rgb(247 100 74))"></div>
      </div>
      <div class="__example">
        <code>1:322bb3;10:9894e5;20:fff</code>
        <div class="__swatch" style="background-image: linear-gradient(in oklab to right, rgb(50 43 179), rgb(152 148 229) 47%, white)"></div>
      </div>
      <div class="__example">
        <code>1:FF000080;10:FF0000</code>
        <div class="__swatch" style="background-image: linear-gradient(in oklab to right, rgb(255 0 0 / 50%), rgb(255 0 0))"></div>
      </div>
      <div class="__example">
        <code>1:00000077;15:6a040f;40:f00</code>
        <div class="__swatch" style="background-image: linear-gradient(in oklab to right, rgb(0 0 0 / 47%), rgb(106 4 15) 36%, rgb(255 0 0))"></div>
      </div>
    </div>
  </div>`;
}

function basemapHelpContent() {
  return unsafeHTML`<div class="help-content">
    <p>
      In addition to the built-in basemaps, custom raster tile layers
      can be used as the background layer. Set the basemap to <code>Custom
      Raster</code>, then paste in the tile URL, which will look something like
      <code>https://example.com/{z}/{x}/{y}.png</code>.
    </p>

    <p>
      <a href="https://leaflet-extras.github.io/leaflet-providers/preview/">Leaflet-providers</a>
      has a large list of (mostly) freely available tile layers, although some
      may require an API key.
    </p>
  </div>`;
}

const GRADIENT_MAX = 255;

const clamp = (x, lo, hi) => Math.min(hi, Math.max(lo, x));
const toHex = (bytes) =>
  bytes.map((c) => c.toString(16).padStart(2, "0")).join("");
const fromHex = (hex) => hex.match(/../g).map((h) => parseInt(h, 16));

function parseGradient(str) {
  const stops = [];
  for (const part of (str || "").split(";")) {
    const match = /^(\d+):([0-9a-f]+)$/i.exec(part);
    if (!match) return null;
    let [_, value, hex] = match;

    if (+value > GRADIENT_MAX) return null;
    else if (hex.length === 3) hex = hex.replace(/./g, (ch) => ch + ch) + "ff";
    else if (hex.length === 6) hex += "ff";
    else if (hex.length !== 8) return null;

    stops.push({ value: +value, color: fromHex(hex) });
  }
  return stops;
}

function formatGradient(stops) {
  return stops
    .map(({ value, color }) => {
      const opaque = color[3] === 255;
      return `${value}:${toHex(opaque ? color.slice(0, 3) : color)}`;
    })
    .join(";");
}

// Heatmap pixel counts are mostly small numbers, so use a log scale to exaggerate difference
const gradientPos = (value) =>
  Math.log(Math.max(value, 1)) / Math.log(GRADIENT_MAX);

const rgbaCss = ([r, g, b, a]) =>
  `rgb(${r} ${g} ${b} / ${(a / 255).toFixed(3)})`;

class GradientEditor {
  constructor(onChange) {
    const { div, input, button, label } = livewire.html;

    this.onChange = onChange;
    this.stops = [];
    this.activeStop = null;
    this.commit = debounce(
      () => this.onChange(formatGradient(this.stops)),
      100,
    );
    this.bar = div({ class: "__bar" });
    this.track = div(
      {
        class: "__track",
        onpointerdown: (ev) => this.onPointerDown(ev),
        onclick: (ev) => {
          const index = ev.target.closest(".__handle")?.dataset.index;
          if (ev.detail === 0 && index) this.select(this.stops[index]);
        },
      },
      this.bar,
    );

    this.colorInput = input({
      type: "color",
      oninput: () =>
        this.updateSelected({
          color: [
            ...fromHex(this.colorInput.value.slice(1)),
            this.activeStop.color[3],
          ],
        }),
    });

    // TODO: drop this slider for <input type="color" alpha> once browser
    // support is there
    this.opacityInput = input({
      type: "range",
      min: 0,
      max: 255,
      oninput: () =>
        this.updateSelected({
          color: [
            ...this.activeStop.color.slice(0, 3),
            +this.opacityInput.value,
          ],
        }),
    });
    this.valueInput = input({
      type: "number",
      min: 1,
      max: GRADIENT_MAX,
      onchange: () =>
        this.updateSelected({
          value: clamp(
            Math.round(+this.valueInput.value) || 1,
            1,
            GRADIENT_MAX,
          ),
        }),
    });
    this.removeButton = button(
      {
        type: "button",
        class: "__remove",
        title: "Remove stop",
        onclick: () => this.removeSelected(),
      },
      unsafeHTML`<svg viewBox="0 0 16 16" width="16" height="16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="M2.5 4h11M6.5 4V2.5h3V4M4 4l.7 9a1.5 1.5 0 0 0 1.5 1.4h3.6a1.5 1.5 0 0 0 1.5-1.4L12 4M6.75 7v4.5M9.25 7v4.5" /></svg>`,
    );

    this.panel = div({ class: "__panel" }, [
      div({ class: "__row" }, [
        this.colorInput,
        label({ class: "__value" }, [this.valueInput, "+ visits"]),
        this.removeButton,
      ]),
      label({ class: "__alpha" }, ["Opacity", this.opacityInput]),
    ]);

    this.element = div({ class: "gradient-editor" }, [this.track, this.panel]);
  }

  setValue(str) {
    const stops = parseGradient(str);
    if (!stops || str === formatGradient(this.stops)) return;
    this.stops = stops;
    this.select(null);
  }

  onPointerDown(ev) {
    if (ev.button !== 0) return;
    ev.preventDefault();

    const rect = this.bar.getBoundingClientRect();
    const valueAt = (x) =>
      Math.round(GRADIENT_MAX ** clamp((x - rect.left) / rect.width, 0, 1));

    let stop = this.stops[ev.target.closest(".__handle")?.dataset.index];
    let changed = false;

    // Add new stop if user clicked on the gradient bar
    if (!stop) {
      if (!this.stops.length || !this.bar.contains(ev.target)) return;
      const value = valueAt(ev.clientX);
      const nearest =
        this.stops.findLast((s) => s.value <= value) ?? this.stops[0];
      stop = { value, color: [...nearest.color] };
      this.stops.push(stop);
      this.render();
      changed = true;
    }

    this.track.setPointerCapture(ev.pointerId);
    const startX = ev.clientX;
    let dragging = false;

    const onMove = (ev) => {
      dragging ||= Math.abs(ev.clientX - startX) > 3;
      if (!dragging) return;
      stop.value = valueAt(ev.clientX);
      changed = true;
      this.render();
    };
    const drag = new AbortController();
    const onUp = (ev) => {
      drag.abort();
      if (!dragging && ev.type === "pointerup") {
        this.select(stop === this.activeStop ? null : stop);
      }
      if (changed) this.commit();
    };
    const opts = { signal: drag.signal };
    this.track.addEventListener("pointermove", onMove, opts);
    this.track.addEventListener("pointerup", onUp, opts);
    this.track.addEventListener("pointercancel", onUp, opts);
  }

  select(stop) {
    if (document.activeElement === this.valueInput) this.valueInput.blur();
    this.selectionListeners?.abort();
    this.activeStop = stop;
    if (stop) {
      this.selectionListeners = new AbortController();
      const { signal } = this.selectionListeners;
      document.addEventListener(
        "pointerdown",
        (ev) => {
          if (!this.element.contains(ev.target)) this.select(null);
        },
        { signal },
      );
      document.addEventListener(
        "keydown",
        (ev) => {
          if (ev.key === "Escape") this.select(null);
        },
        { signal },
      );
    }
    this.render();
  }

  updateSelected({ color, value }) {
    if (color) this.activeStop.color = color;
    if (value) this.activeStop.value = value;
    this.render();
    this.commit();
  }

  removeSelected() {
    this.stops = this.stops.filter((s) => s !== this.activeStop);
    this.select(null);
    this.commit();
  }

  render() {
    this.stops.sort((a, b) => a.value - b.value);
    const pos = (value) => `${gradientPos(value) * 100}%`;
    const colorStops = this.stops.map(
      (s) => `${rgbaCss(s.color)} ${pos(s.value)}`,
    );
    this.bar.style.setProperty(
      "--gradient",
      `linear-gradient(to right, transparent ${pos(this.stops[0].value)}, ${colorStops.join(", ")})`,
    );

    if (this.handles?.length !== this.stops.length) {
      const { button, span } = livewire.html;
      this.handles = this.stops.map(() =>
        button({ type: "button", class: "__handle" }, span({})),
      );
      this.track.replaceChildren(this.bar, ...this.handles);
    }

    this.stops.forEach((stop, i) => {
      const el = this.handles[i];
      el.dataset.index = i;
      el.title = `${stop.value}+ visits`;
      el.style.left = `calc(var(--handle-size) / 2 + ${gradientPos(stop.value)} * (100% - var(--handle-size)))`;
      el.style.setProperty("--color", rgbaCss(stop.color));
      el.classList.toggle("--selected", stop === this.activeStop);
    });

    const stop = this.activeStop;
    this.panel.hidden = !stop;
    if (stop) {
      this.colorInput.value = `#${toHex(stop.color.slice(0, 3))}`;
      this.opacityInput.value = stop.color[3];
      if (document.activeElement !== this.valueInput)
        this.valueInput.value = stop.value;
      this.removeButton.disabled = this.stops.length <= 1;
    }
  }
}
