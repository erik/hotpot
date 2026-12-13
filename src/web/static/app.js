const solidBasemapStyle = (color) => ({
  version: 8,
  sources: {},
  layers: [
    {
      id: "background",
      type: "background",
      paint: { "background-color": color },
    },
  ],
});

const {
  button,
  div,
  fieldset,
  form,
  input,
  label,
  option,
  optgroup,
  select,
  span,
  textarea,
} = livewire.html;

const mapStyleEmpty = { version: 8, sources: {}, layers: [] };

const BASEMAP_GROUPS = [
  {
    label: "Dark",
    theme: "dark",
    basemaps: [
      ["dark", "Dark"],
      ["dark-matter-nolabels", "Dark (no labels)"],
      ["fiord", "Fiord"],
      ["none-black", "Solid Black"],
    ],
  },
  {
    label: "Light",
    theme: "light",
    basemaps: [
      ["positron", "Light"],
      ["positron-nolabels", "Light (no labels)"],
      ["bright", "Bright"],
      ["none-white", "Solid White"],
    ],
  },
];

function basemapStyle(basemap, rasterUrl) {
  switch (basemap) {
    case "none-black":
      return solidBasemapStyle("black");
    case "none-white":
      return solidBasemapStyle("white");
    case "raster":
      if (!rasterUrl) return mapStyleEmpty;
      return {
        version: 8,
        sources: {
          raster: {
            type: "raster",
            tiles: [rasterUrl],
            tileSize: 256,
          },
        },
        layers: [
          {
            id: "raster",
            type: "raster",
            source: "raster",
            minzoom: 0,
            maxzoom: 22,
          },
        ],
      };
    case "dark":
    case "positron":
    case "fiord":
    case "bright":
      return `https://tiles.openfreemap.org/styles/${basemap}`;
    case "dark-matter-nolabels":
    case "positron-nolabels":
      return `https://basemaps.cartocdn.com/gl/${basemap}-gl-style/style.json`;
    default:
      return "https://tiles.openfreemap.org/styles/dark";
  }
}

function getUrlHashParameters() {
  const params = {};
  for (const part of window.location.hash.slice(1).split("&")) {
    const [k, v] = part.split("=");
    if (k !== "map" && v) {
      params[k] = decodeURIComponent(v);
    }
  }
  return params;
}

function setUrlHashParameters(params) {
  // Maplibre sets the `map` param, we set the rest
  const parts = window.location.hash
    .slice(1)
    .split("&")
    .filter((p) => p.startsWith("map="));

  parts.push(encodeQueryString(params));
  window.history.replaceState(null, "", "#" + parts.filter(Boolean).join("&"));
}

// Base layer keys are unprefixed (keeps old links working), overlays are "1.filter", "2.filter", ...
const MAX_LAYERS = 5;
const LAYER_KEYS = ["before", "after", "filter", "color", "gradient"];

function parseUrlHash() {
  const global = {};
  const layers = [{}];
  for (const [key, value] of Object.entries(getUrlHashParameters())) {
    const [, index = 0, name] = /^(?:(\d+)\.)?(.*)$/.exec(key);
    if (LAYER_KEYS.includes(name)) (layers[index] ??= {})[name] = value;
    else global[key] = value;
  }
  return { global, layers: layers.filter(Boolean).slice(0, MAX_LAYERS) };
}

function writeHash() {
  const keys = Object.keys(options).filter((k) => !k.startsWith("$"));
  setUrlHashParameters(
    Object.fromEntries([
      ...keys.map((k) => [k, options[k]]),
      ...ui.layers.flatMap((layer, i) =>
        LAYER_KEYS.map((k) => [i ? `${i}.${k}` : k, layer.state[k]]),
      ),
    ]),
  );
}

function createOptions(params) {
  return livewire.state({
    size: params.size ?? "512",
    basemap: params.basemap ?? "dark",
    rasterUrl: params.rasterUrl ?? null,

    $rasterUrl: ({ basemap, rasterUrl }) =>
      basemap === "raster"
        ? // Replace common template params from leaflet raster layers
          rasterUrl
            ?.replace("{r}", "@2x")
            .replace("{ext}", "png")
            .replace("{s}", "a")
        : null,

    $styleUrl: ({ basemap, $rasterUrl }) => basemapStyle(basemap, $rasterUrl),
  });
}

function createLayerState(params) {
  const stops = parseGradient(params.gradient);

  const color = stops
    ? null
    : (gradientsByName[params.color] ?? GRADIENT_PRESETS[0]).name;
  const gradient =
    stops && formatGradient(stops.toSorted((a, b) => a.value - b.value));

  return livewire.state({
    before: params.before ?? null,
    after: params.after ?? null,
    filter: params.filter ?? null,
    color,
    gradient,

    $stops: ({ color, gradient }) => gradient ?? gradientsByName[color].stops,
    $queryString: ({ before, after, filter, color, gradient }) =>
      encodeQueryString({ before, after, filter, color, gradient }),
    $tileUrl: ({ $queryString }) => "/tile/{z}/{x}/{y}{ratio}?" + $queryString,
  });
}

const currentYear = new Date().getFullYear();
const FILTER_PRESETS = [
  { name: "This year", after: `${currentYear}-01-01` },
  {
    name: "Last year",
    after: `${currentYear - 1}-01-01`,
    before: `${currentYear}-01-01`,
  },
  {
    name: "Cycling",
    filter:
      'activity_type like "%ride%" || activity_type like "%cycl%" || activity_type like "%biking%"',
  },
  { name: "Running", filter: 'activity_type like "%run%"' },
  { name: "Hiking", filter: 'activity_type like "%hik%"' },
  { name: "> 50 km", filter: "total_distance > 50" },
  { name: "> 100 km", filter: "total_distance > 100" },
  { name: "> 250 km", filter: "total_distance > 250" },
  { name: "Moving time > 1 hr", filter: "moving_time > 3600" },
  { name: "Moving time > 4 hr", filter: "moving_time > 14400" },
  { name: "Moving time > 8 hr", filter: "moving_time > 28800" },
  { name: "Moving time > 16 hr", filter: "moving_time > 57600" },
  { name: "Elevation gain > 500 m", filter: "elevation_gain > 500" },
  { name: "Elevation gain > 1000 m", filter: "elevation_gain > 1000" },
  { name: "Elevation gain > 2500 m", filter: "elevation_gain > 2500" },
  { name: "Elevation gain > 5000 m", filter: "elevation_gain > 5000" },
];

const FILTER_KEYS = ["after", "before", "filter"];
const filterKey = (f) => JSON.stringify(FILTER_KEYS.map((k) => f[k] || null));
const ALL_ACTIVITIES = filterKey({});

function loadSavedFilters() {
  try {
    return JSON.parse(window.localStorage.getItem("saved-filters")) ?? [];
  } catch {
    return [];
  }
}

function storeSavedFilters(saved) {
  window.localStorage.setItem("saved-filters", JSON.stringify(saved));
  ui.savedFilters = saved;
}

function syncFilterSelect({ state, status }) {
  const key = filterKey(state);
  const preset = FILTER_PRESETS.find((f) => filterKey(f) === key);
  const saved = !preset && ui.savedFilters.find((f) => filterKey(f) === key);
  const isCustomized =
    key === ALL_ACTIVITIES ? status.filterFieldsExpanded : !preset && !saved;

  if (key === ALL_ACTIVITIES) {
    status.editedFrom = null;
  } else if (!isCustomized) {
    status.editedFrom = { name: (preset ?? saved).name, saved: !!saved };
  }
  status.filterFieldsExpanded ||= isCustomized;
  status.filterSelection = isCustomized ? "custom" : key;
}

function selectFilterOption(layer, value) {
  layer.status.filterFieldsExpanded = value === "new";
  const values = JSON.parse(value === "new" ? ALL_ACTIVITIES : value);
  values.forEach((filterValue, index) => {
    layer.state[FILTER_KEYS[index]] = filterValue;
  });
  syncFilterSelect(layer);
}

let nextLayerId = 0;

function addLayer(params) {
  const state = createLayerState(params);
  const editor = new GradientEditor((gradient) => {
    state.gradient = gradient;
    state.color = null;
  });
  const id = nextLayerId++;
  const layer = {
    id,
    mapId: `hotpot-${id}`,
    state,
    status: livewire.state({
      activityCount: null,
      warnings: null,
      visible: true,
      filterFieldsExpanded: false,
      filterSelection: ALL_ACTIVITIES,
      editedFrom: null,
    }),
    editor,
  };
  layer.pane = layerPane(layer, options, ui);
  ui.layers = [...ui.layers, layer];

  state
    .listen(FILTER_KEYS, () => syncFilterSelect(layer))
    .listen(["$stops"], ({ $stops }) => editor.setValue($stops))
    .listen(["$tileUrl"], ({ $tileUrl }) => {
      if (!styleReady || !ui.layers.includes(layer)) return;
      const source = map.getSource(layer.mapId);
      source ? source.setTiles([$tileUrl]) : addMapLayer(layer);
    })
    .listen(["$queryString"], () => {
      if (layer === ui.activeLayer) inspector?.clear();
    })
    .listen(LAYER_KEYS, writeHash);
  watchActivityCount(state, layer.status);

  return layer;
}

function removeLayer(layer) {
  ui.layers = ui.layers.filter((l) => l !== layer);
  layer.editor.destroy();
  if (styleReady) {
    map.removeLayer(layer.mapId);
    map.removeSource(layer.mapId);
  }
  if (ui.activeLayer === layer) ui.activeLayer = ui.layers.at(-1);
  if (ui.layers.length === 1 && !ui.layers[0].status.visible)
    toggleLayerVisibility(ui.layers[0]);
}

function toggleLayerVisibility(layer) {
  layer.status.visible = !layer.status.visible;
  if (layer === ui.activeLayer) inspector?.clear();
  if (styleReady) {
    map.setLayoutProperty(
      layer.mapId,
      "visibility",
      layer.status.visible ? "visible" : "none",
    );
  }
}

function updateMapTileSources() {
  for (const { id } of map.getStyle().layers) {
    if (!id.startsWith("hotpot-")) continue;
    map.removeLayer(id);
    map.removeSource(id);
  }

  ui.layers.forEach(addMapLayer);
  inspector?.addLayers();
}

function addMapLayer({ state, status, mapId }) {
  map
    .addSource(mapId, {
      type: "raster",
      tiles: [state.$tileUrl],
      tileSize: +options.size,
      minzoom: 0,
      maxzoom: 16,
    })
    .addLayer(
      {
        id: mapId,
        type: "raster",
        source: mapId,
        layout: { visibility: status.visible ? "visible" : "none" },
      },
      map.getLayer("selection") ? "selection" : undefined,
    );
}

function renderSettingsOverlay(options, ui) {
  const tabs = layerTabs(ui);
  const globalSettings = fieldset({}, [
    basemapRow(options, ui),
    rasterUrlRow(options),
    tileSizeRow(options),
  ]);

  const overlayClass = () => (ui.settingsOpen ? "open" : null);

  return div({ id: "map-overlay", class: overlayClass }, [
    div({ class: "panel" }, [
      panelHeader(ui),
      div(
        {
          class: "panel-body",
          id: "settings-body",
          inert: () => !ui.settingsOpen,
        },
        div({ class: "panel-body-inner" }, [
          form({ class: "settings" }, () => [
            tabs,
            ...ui.layers.map((layer) => layer.pane),
            globalSettings,
          ]),
          div(
            { id: "warnings-container" },
            () => ui.activeLayer.status.warnings,
          ),
        ]),
      ),
    ]),
  ]);
}

function watchActivityCount(state, status) {
  state.listen(["$queryString"], async ({ $queryString }) => {
    const [code, text] = await fetch(`/api/activity-count?${$queryString}`)
      .then(async (res) => [res.status, await res.text()])
      .catch((err) => [500, err.toString()]);

    if (code < 300) {
      status.activityCount = text;
      status.warnings = null;
    } else {
      status.warnings = text;
    }
  });
}

function panelHeader(ui) {
  return div({ class: "panel-header" }, [
    button(
      {
        type: "button",
        class: "panel-toggle",
        onclick: () => {
          ui.settingsOpen = !ui.settingsOpen;
        },
      },
      [
        unsafeHTML`<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M4 6h8M16 6h4M4 12h2M10 12h10M4 18h10M18 18h2" /><circle cx="14" cy="6" r="2" /><circle cx="8" cy="12" r="2" /><circle cx="16" cy="18" r="2" /></svg>`,
        span({ class: "panel-title" }, "Settings"),
      ],
    ),
    button(
      {
        type: "button",
        id: "help-modal-link",
        class: "modal-link",
        onclick: () => createHelpModal(),
      },
      "Help",
    ),
  ]);
}

function layerTabs(ui) {
  const view = livewire.state({ dragged: null });
  const single = () => ui.layers.length === 1;

  const copyTileUrl = async () => {
    const url =
      window.location.origin +
      ui.activeLayer.state.$tileUrl.replace("{ratio}", "");
    if (navigator.share) {
      await navigator.share({ url });
    } else {
      await navigator.clipboard.writeText(url);
    }
    ui.copied = "tileUrl";
  };

  const addButton = button(
    {
      type: "button",
      class: "__add",
      title: "Add layer",
      hidden: () => ui.layers.length >= MAX_LAYERS,
      onclick: () => {
        ui.activeLayer = addLayer({ color: "glacier" });
      },
    },
    "+",
  );

  const copyButton = button(
    {
      type: "button",
      class: "__copy-url",
      title: "Copy the selected layer's XYZ tile URL for use in QGIS, JOSM, etc.",
      onclick: copyTileUrl,
    },
    () => (ui.copied === "tileUrl" ? "Copied!" : "Copy tile URL"),
  );

  const startDrag = (ev, layer) => {
    // left click drag only
    if (ev.button !== 0) return;
    const tabs = ev.currentTarget.parentElement;
    const { pointerId, clientX: startX } = ev;

    const onMove = (ev) => {
      if (ev.pointerId !== pointerId) return;
      // 3px threshold for detecting drags
      if (!view.dragged && Math.abs(ev.clientX - startX) <= 3) return;

      view.dragged = layer;
      const index = ui.layers.filter((l, i) => {
        const rect = tabs.children[i].getBoundingClientRect();
        return l !== layer && rect.left + rect.width / 2 < ev.clientX;
      }).length;

      if (ui.layers[index] !== layer)
        ui.layers = ui.layers
          .filter((l) => l !== layer)
          .toSpliced(index, 0, layer);
    };

    const drag = new AbortController();
    const onUp = (ev) => {
      if (ev.pointerId !== pointerId) return;
      drag.abort();
      view.dragged = null;
    };

    const opts = { signal: drag.signal };
    document.addEventListener("pointermove", onMove, opts);
    document.addEventListener("pointerup", onUp, opts);
    document.addEventListener("pointercancel", onUp, opts);
  };

  return div({ class: "layer-tabs" }, () => [
    ...ui.layers.map((layer, index) =>
      div(
        {
          class: () =>
            [
              "__tab tab",
              ui.activeLayer === layer && "--active",
              view.dragged === layer && "--dragging",
            ]
              .filter((it) => !!it)
              .join(" "),
          onpointerdown: (ev) => startDrag(ev, layer),
        },
        [
          button(
            {
              type: "button",
              class: "__visibility",
              hidden: single,
              title: () => (layer.status.visible ? "Hide layer" : "Show layer"),
              onclick: () => toggleLayerVisibility(layer),
            },
            () =>
              unsafeHTML`<svg viewBox="0 0 16 16" width="12" height="12" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="M1.5 8S4 3.5 8 3.5 14.5 8 14.5 8 12 12.5 8 12.5 1.5 8 1.5 8z" /><circle cx="8" cy="8" r="2" />${layer.status.visible ? "" : '<path d="M2.5 2.5l11 11" />'}</svg>`,
          ),
          button(
            {
              type: "button",
              onclick: () => {
                ui.activeLayer = layer;
              },
            },
            `Layer ${index + 1}`,
          ),
          button(
            {
              type: "button",
              class: "__remove",
              title: "Remove layer",
              hidden: single,
              onclick: () => removeLayer(layer),
            },
            "×",
          ),
        ],
      ),
    ),
    addButton,
    copyButton,
  ]);
}

function layerPane(layer, options, ui) {
  return fieldset(
    { class: "layer-pane", hidden: () => ui.activeLayer !== layer },
    [
      filterSelectRow(layer, ui),
      filterFields(layer),
      gradientRow(layer, options, ui),
    ],
  );
}

function filterSelectRow(layer, ui) {
  const { id, state, status } = layer;

  const saveFilter = () => {
    const { editedFrom } = status;
    const name = window
      .prompt("Save filter as", editedFrom?.saved ? editedFrom.name : "")
      ?.trim();
    if (!name) return;
    const filter = {
      name,
      ...Object.fromEntries(FILTER_KEYS.map((key) => [key, state[key]])),
    };
    storeSavedFilters([
      ...ui.savedFilters.filter((f) => f.name !== name),
      filter,
    ]);
  };

  const deleteFilter = () => {
    const { name } = status.editedFrom;
    storeSavedFilters(ui.savedFilters.filter((f) => f.name !== name));
    selectFilterOption(layer, ALL_ACTIVITIES);
  };

  const isCustom = () => status.filterSelection === "custom";
  const isAllActivities = () => filterKey(state) === ALL_ACTIVITIES;

  const filterOptions = () => {
    const { filterSelection, editedFrom } = status;
    const toOption = (filter) =>
      option(
        {
          value: filterKey(filter),
          selected: filterKey(filter) === filterSelection,
        },
        filter.name,
      );

    return [
      option(
        {
          value: ALL_ACTIVITIES,
          selected: filterSelection === ALL_ACTIVITIES,
        },
        "All activities",
      ),
      optgroup({ label: "Presets" }, FILTER_PRESETS.map(toOption)),
      ui.savedFilters.length
        ? optgroup({ label: "Saved" }, ui.savedFilters.map(toOption))
        : null,
      option({ value: "new" }, "New filter…"),
      option(
        {
          value: "custom",
          disabled: true,
          hidden: true,
          selected: filterSelection === "custom",
        },
        editedFrom ? `${editedFrom.name} (edited)` : "Custom",
      ),
    ];
  };

  return div({ class: "form-row" }, [
    label({ for: `filter-select-${id}` }, "Activities"),
    select(
      {
        id: `filter-select-${id}`,
        onchange: (ev) => {
          selectFilterOption(layer, ev.target.value);
          ev.target.value = status.filterSelection;
        },
      },
      filterOptions,
    ),
    div({ class: "activity-count-row" }, [
      span(
        {},
        () => status.activityCount && `${status.activityCount} activities`,
      ),
      span({}, [
        button(
          {
            type: "button",
            class: "modal-link",
            hidden: () => isCustom() || isAllActivities(),
            onclick: () => {
              status.filterFieldsExpanded = !status.filterFieldsExpanded;
            },
          },
          () => (status.filterFieldsExpanded ? "Hide" : "Edit"),
        ),
        button(
          {
            type: "button",
            class: "modal-link",
            hidden: () => !isCustom() || isAllActivities(),
            onclick: saveFilter,
          },
          "Save",
        ),
        button(
          {
            type: "button",
            class: "modal-link",
            hidden: () => isCustom() || !status.editedFrom?.saved,
            onclick: deleteFilter,
          },
          "Delete",
        ),
      ]),
    ]),
  ]);
}

function filterFields(layer) {
  const { status } = layer;

  return div(
    {
      class: () =>
        status.filterFieldsExpanded ? "filter-fields --open" : "filter-fields",
      inert: () => !status.filterFieldsExpanded,
    },
    div({ class: "__inner" }, [
      dateRow(layer, "after", "Start Date"),
      dateRow(layer, "before", "End Date"),
      filterRow(layer),
    ]),
  );
}

function dateRow({ id, state }, key, text) {
  return div({ class: "form-row" }, [
    label({ for: `${key}-${id}` }, text),
    input({
      type: "date",
      name: key,
      id: `${key}-${id}`,
      value: () => state[key] ?? "",
      oninput: (ev) => (state[key] = ev.target.value),
    }),
  ]);
}

function filterRow({ id, state }) {
  return div({ class: "form-row --top" }, [
    label({ for: `filter-${id}` }, "Filter"),
    textarea({
      name: "filter",
      id: `filter-${id}`,
      placeholder: "e.g. elevation_gain > 1000",
      value: () => state.filter ?? "",
      oninput: debounce((ev) => (state.filter = ev.target.value)),
    }),
    button(
      {
        type: "button",
        class: "modal-link property-modal-link",
        onclick: () => createPropertyModal(ACTIVITY_PROPERTIES),
      },
      "Properties",
    ),
  ]);
}

function gradientRow({ id, state, editor }, options, ui) {
  const onPresetChange = (ev) => {
    state.color = ev.target.value;
    state.gradient = null;
    if (!ui.basemapModified && ui.layers.length === 1) {
      const { theme } = gradientsByName[state.color];
      options.basemap = basemapForTheme(options.basemap, theme);
    }
  };

  const copyGradient = async () => {
    await navigator.clipboard.writeText(state.$stops);
    ui.copied = `gradient-${id}`;
  };

  // "blue-red" => "Blue/Red"
  function presetLabel(name) {
    return name.replace(
      /(^|-)(.)/g,
      (_, sep, ch) => (sep && "/") + ch.toUpperCase(),
    );
  }

  return div({ class: "form-row" }, [
    div({ class: "field-label" }, [
      label({ for: `preset-select-${id}` }, "Gradient"),
      button(
        {
          type: "button",
          class: () =>
            ui.copied === `gradient-${id}`
              ? "icon-button --copied"
              : "icon-button",
          title: "Copy gradient",
          onclick: copyGradient,
        },
        unsafeHTML`
          <svg class="__copy" viewBox="0 0 16 16" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linejoin="round"><rect x="5.5" y="5.5" width="8" height="8" rx="1.5" /><path d="M10.5 3.5v-.5a1.5 1.5 0 0 0-1.5-1.5H4A1.5 1.5 0 0 0 2.5 3v5A1.5 1.5 0 0 0 4 9.5h.5" /></svg>
          <svg class="__check" viewBox="0 0 16 16" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round"><path d="M3 8.5l3 3 7-7" /></svg>`,
      ),
    ]),
    select(
      {
        id: `preset-select-${id}`,
        onchange: onPresetChange,
        value: () => state.color ?? "custom",
      },
      [
        option({ value: "custom", disabled: true, hidden: true }, "Custom"),
        ...BASEMAP_GROUPS.map(({ theme, label }) =>
          optgroup(
            { label },
            GRADIENT_PRESETS.filter((p) => p.theme === theme).map((p) =>
              option({ value: p.name }, presetLabel(p.name)),
            ),
          ),
        ),
      ],
    ),
    editor.element,
  ]);
}

function basemapRow(options, ui) {
  return div({ class: "form-row" }, [
    label({ for: "basemap-select" }, "Base Map"),
    select(
      {
        name: "basemap",
        id: "basemap-select",
        oninput: (ev) => {
          ui.basemapModified = true;
          options.basemap = ev.target.value;
        },
        value: () => options.basemap,
      },
      [
        ...BASEMAP_GROUPS.map(({ label, basemaps }) =>
          optgroup(
            { label },
            basemaps.map(([value, text]) => option({ value }, text)),
          ),
        ),
        option({ value: "raster" }, "Custom Raster"),
      ],
    ),
  ]);
}

function rasterUrlRow(options) {
  return div(
    { class: "form-row", hidden: () => options.basemap !== "raster" },
    [
      label({ for: "rasterUrl" }, "Raster URL"),
      input({
        name: "rasterUrl",
        id: "rasterUrl",
        placeholder: "https://tile.example.com/{z}/{x}/{y}.png",
        value: options.rasterUrl,
        oninput: debounce((ev) => (options.rasterUrl = ev.target.value)),
      }),
    ],
  );
}

function tileSizeRow(options) {
  return div({ class: "form-row" }, [
    label({ for: "size" }, "Tile Size"),
    select(
      {
        name: "size",
        id: "size",
        value: options.size,
        oninput: (ev) => (options.size = ev.target.value),
      },
      [option({ value: "256" }, "256px"), option({ value: "512" }, "512px")],
    ),
  ]);
}

// Return matching (same position) basemap when switching from dark -> light (or
// vice versa)
function basemapForTheme(currentBase, newTheme) {
  const [dark, light] = BASEMAP_GROUPS.map((group) =>
    group.basemaps.map(([key]) => key),
  );
  const idx = dark.includes(currentBase)
    ? dark.indexOf(currentBase)
    : light.indexOf(currentBase);
  if (idx === -1) return currentBase;
  return newTheme === "dark" ? dark[idx] : light[idx];
}

const gradientsByName = Object.fromEntries(
  GRADIENT_PRESETS.map((p) => [p.name, p]),
);
const urlParams = parseUrlHash();
const options = createOptions(urlParams.global);

const ui = livewire.state({
  settingsOpen: false,
  copied: null,
  basemapModified: false,
  layers: [],
  activeLayer: null,
  savedFilters: loadSavedFilters(),
});
const resetCopied = debounce(() => (ui.copied = null), 1500);
ui.listen(["copied"], ({ copied }) => copied && resetCopied());

const map = new maplibregl.Map({
  container: "map",
  center: [0, 0],
  zoom: 3,
  minZoom: 1,
  hash: "map",
});
const inspector = INSPECT_ENABLED
  ? new ActivityInspector(map, () =>
      ui.activeLayer.status.visible ? ui.activeLayer.state.$queryString : null,
    )
  : null;
let styleReady = false;

urlParams.layers.forEach((params) => addLayer(params));
ui.activeLayer = ui.layers[0];

document.body.append(renderSettingsOverlay(options, ui));

// GlobeControl reads the style's projection, so set the style before adding controls
options
  .listen(["$styleUrl", "size"], ({ $styleUrl }) => {
    styleReady = false;
    map.setStyle($styleUrl, {
      transformStyle: (previousStyle, nextStyle) => ({
        ...nextStyle,
        projection: previousStyle?.projection ?? { type: "mercator" },
        sky: { "atmosphere-blend": 0 },
      }),
    });
    map.once("styledata", () => {
      styleReady = true;
      updateMapTileSources();
    });
  })
  .listen(
    Object.keys(options).filter((k) => !k.startsWith("$")),
    writeHash,
  );

map.addControl(new maplibregl.NavigationControl());
map.addControl(new maplibregl.GlobeControl());
map.addControl(
  new maplibregl.GeolocateControl({ fitBoundsOptions: { maxZoom: 10 } }),
);
UPLOADS_ENABLED && map.addControl(new UploadButton(), "top-right");
const exportButton = RENDER_ENABLED
  ? new ExportButton(() => ui.layers[0].state.$queryString)
  : null;
exportButton && map.addControl(exportButton, "top-right");

ui.listen(["activeLayer"], () => inspector?.clear()).listen(["layers"], () => {
  if (styleReady) {
    const beforeId = map.getLayer("selection") ? "selection" : undefined;
    ui.layers.forEach(({ mapId }) => map.moveLayer(mapId, beforeId));
  }
  inspector?.clear();
  exportButton?.setDisabled(ui.layers.length > 1);
  writeHash();
});
ui.listen(["savedFilters"], ({ layers }) => layers.forEach(syncFilterSelect));

// On mobile, close settings panel on map click
map.getContainer().addEventListener(
  "click",
  (ev) => {
    if (!matchMedia("(pointer: coarse)").matches) return;
    if (!ui.settingsOpen) return;
    if (!map.getCanvasContainer().contains(ev.target)) return;
    ev.stopPropagation();
    ui.settingsOpen = false;
  },
  { capture: true },
);
