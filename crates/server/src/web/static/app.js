const MAX_LAYERS = 5;
const LAYER_KEYS = ["before", "after", "filter", "color", "gradient"];
const APP_KEYS = ["basemap", "rasterUrl"];

function readUrlHash() {
  const app = {};
  const layers = [{}];
  const parts = window.location.hash.slice(1).split("&");
  for (const part of parts) {
    let [key, value] = part.split("=");
    if (!value) continue;

    value = decodeURIComponent(value);

    // base layer is `before`, overlays are `1.before`, `2.before`, etc.
    const [, idx = 0, name] = /^(?:(\d+)\.)?(.*)$/.exec(key);
    if (LAYER_KEYS.includes(name)) {
      const layer = (layers[idx] ??= {});
      layer[name] = value;
    } else if (APP_KEYS.includes(key)) {
      app[key] = value;
    }
  }
  return { app, layers: layers.filter((it) => !!it).slice(0, MAX_LAYERS) };
}

function writeUrlHash() {
  // Maplibre writes the `map` param, we handle the rest
  const mapPosition = window.location.hash
    .slice(1)
    .split("&")
    .filter((p) => p.startsWith("map="));

  const params = Object.fromEntries([
    ...APP_KEYS.map((k) => [k, app[k]]),
    ...app.layers.flatMap(({ state }, index) =>
      LAYER_KEYS.map((k) => [index > 0 ? `${index}.${k}` : k, state[k]]),
    ),
  ]);

  const parts = [...mapPosition, encodeQueryString(params)].filter((p) => !!p);
  window.history.replaceState(null, "", "#" + parts.join("&"));
}

const BASEMAP_GROUPS = [
  {
    label: "Dark",
    theme: "dark",
    basemaps: [
      ["dark", "Dark"],
      ["dark-matter-nolabels", "Dark (no labels)"],
      ["fiord", "Fiord"],
      ["colorful-dark", "Colorful Dark"],
      ["gray-dark", "Dark Gray"],
      ["muted-dark", "Muted Dark"],
      ["none-black", "Solid Black"],
      ["satellite", "Satellite"],
    ],
  },
  {
    label: "Light",
    theme: "light",
    basemaps: [
      ["positron", "Light"],
      ["positron-nolabels", "Light (no labels)"],
      ["bright", "Bright"],
      ["colorful", "Colorful"],
      ["gray", "Gray"],
      ["muted", "Muted"],
      ["none-white", "Solid White"],
    ],
  },
];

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
const mapStyleEmpty = { version: 8, sources: {}, layers: [] };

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
            // Replace common template params from leaflet raster layers
            tiles: [
              rasterUrl
                .replace("{r}", "@2x")
                .replace("{ext}", "png")
                .replace("{s}", "a"),
            ],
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
    case "colorful":
    case "colorful-dark":
    case "gray":
    case "gray-dark":
    case "muted":
    case "muted-dark":
    case "satellite":
      return `https://tiles.versatiles.org/assets/styles/${basemap}/style.json`;
  }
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
  return (newTheme === "dark" ? dark : light)[idx] ?? currentBase;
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
const filterKey = (values) =>
  JSON.stringify(FILTER_KEYS.map((k) => values[k] || null));
const ALL_ACTIVITIES = filterKey({});

function loadSaved(key) {
  try {
    return JSON.parse(window.localStorage.getItem(key)) ?? [];
  } catch {
    return [];
  }
}

function syncFilterSelection(state) {
  const key = filterKey(state);
  const preset = FILTER_PRESETS.find((f) => filterKey(f) === key);
  const saved = !preset && app.savedFilters.find((f) => filterKey(f) === key);
  const custom =
    key === ALL_ACTIVITIES ? state.filterFieldsExpanded : !preset && !saved;

  if (key === ALL_ACTIVITIES) {
    state.editedFrom = null;
  } else if (!custom) {
    state.editedFrom = { name: (preset || saved).name, saved: !!saved };
  }
  state.filterFieldsExpanded ||= custom;
  state.filterSelection = custom ? "custom" : key;
}

function selectFilter(state, value) {
  state.filterFieldsExpanded = value === "new";
  const values = JSON.parse(value === "new" ? ALL_ACTIVITIES : value);
  values.forEach((filterValue, index) => {
    state[FILTER_KEYS[index]] = filterValue;
  });
  syncFilterSelection(state);
}
const gradientsByName = Object.fromEntries(
  GRADIENT_PRESETS.map((p) => [p.name, p]),
);

const tileUrl = ({ state }) =>
  `${backend.tileUrl}/{z}/{x}/{y}${app.resolution}?${state.$queryString}`;
const setTiles = (layer) => map.getSource(layer.id)?.setTiles([tileUrl(layer)]);

let nextLayerId = 0;

function createLayer({ color, gradient, ...params }) {
  const stops = parseGradient(gradient);
  const state = livewire.state({
    before: null,
    after: null,
    filter: null,
    ...params,
    color: stops ? null : (gradientsByName[color] ?? GRADIENT_PRESETS[0]).name,
    gradient:
      stops && formatGradient(stops.toSorted((a, b) => a.value - b.value)),
    visible: true,
    activityCount: null,
    warnings: null,
    filterFieldsExpanded: false,
    filterSelection: ALL_ACTIVITIES,
    editedFrom: null,

    $stops: ({ color, gradient }) => gradient ?? gradientsByName[color].stops,
    $queryString: ({ before, after, filter, color, gradient }) =>
      encodeQueryString({ before, after, filter, color, gradient }),
  });

  const id = `hotpot-${nextLayerId++}`;
  const editor = new GradientEditor((gradient) => {
    state.gradient = gradient;
    state.color = null;
  });
  const layer = { id, state, editor };
  layer.pane = LayerPane(layer);

  state
    .listen(FILTER_KEYS, () => syncFilterSelection(state))
    .listen(["$stops"], ({ $stops }) => editor.setValue($stops))
    .listen(["$queryString"], () => setTiles(layer))
    .listen(["visible"], ({ visible }) => {
      if (!map.getLayer(id)) return;
      map.setLayoutProperty(id, "visibility", visible ? "visible" : "none");
    })
    .listen(["$queryString"], async ({ $queryString }) => {
      const [ok, text] = await backend.activityCount($queryString)
        .then(async (res) => [res.ok, await res.text()])
        .catch((err) => [false, err.toString()]);

      if ($queryString !== state.$queryString) return;
      if (ok) state.activityCount = text;
      state.warnings = ok ? null : text;
    })
    .listen(LAYER_KEYS, writeUrlHash);

  return layer;
}

function removeLayer(layer) {
  layer.editor.select(null);
  app.layers = app.layers.filter((l) => l !== layer);
  if (app.activeLayer === layer) app.activeLayer = app.layers.at(-1);
  if (app.layers.length === 1) app.layers[0].state.visible = true;
}

function bindMapLayers() {
  let styleReady = false;

  const sync = () => {
    if (!styleReady) return;
    for (const id of map.getLayersOrder()) {
      if (id.startsWith("hotpot-") && !app.layers.some((l) => l.id === id)) {
        map.removeLayer(id);
        map.removeSource(id);
      }
    }
    const beforeId = map.getLayer("selection") ? "selection" : undefined;
    for (const layer of app.layers) {
      const { id, state } = layer;
      if (map.getSource(id)) {
        map.moveLayer(id, beforeId);
        continue;
      }
      map
        .addSource(id, {
          type: "raster",
          tiles: [tileUrl(layer)],
          tileSize: 512,
          minzoom: 0,
          maxzoom: 16,
        })
        .addLayer(
          {
            id,
            type: "raster",
            source: id,
            layout: { visibility: state.visible ? "visible" : "none" },
          },
          beforeId,
        );
    }
  };

  map.on("style.load", () => {
    styleReady = true;
    sync();
    inspector?.addLayers();
  });

  app
    .listen(["$style"], ({ $style }) => {
      styleReady = false;
      map.setStyle($style, {
        diff: false,
        transformStyle: (prev, next) => ({
          ...next,
          projection: prev?.projection ?? { type: "mercator" },
          sky: { "atmosphere-blend": 0 },
        }),
      });
    })
    .listen(["layers"], sync)
    .listen(["resolution"], () => app.layers.forEach(setTiles));
}

const {
  button,
  div,
  fieldset,
  form,
  input,
  label,
  optgroup,
  option,
  select,
  span,
  textarea,
} = livewire.html;

function LayerPane(layer) {
  const fieldId = (name) => `${name}-${layer.id}`;

  return fieldset(
    { class: "layer-pane", hidden: () => app.activeLayer !== layer },
    [
      FilterRow(layer.state, fieldId),
      FilterFields(layer.state, fieldId),
      GradientRow(layer, fieldId),
    ],
  );
}

function FilterRow(state, fieldId) {
  const isCustom = () => state.filterSelection === "custom";
  const isAllActivities = () => filterKey(state) === ALL_ACTIVITIES;

  const saveFilter = () => {
    const { editedFrom } = state;
    const name = window
      .prompt("Save filter as", editedFrom?.saved ? editedFrom.name : "")
      ?.trim();
    if (!name) return;

    const filter = {
      name,
      ...Object.fromEntries(FILTER_KEYS.map((k) => [k, state[k]])),
    };
    app.savedFilters = [
      ...app.savedFilters.filter((f) => f.name !== name),
      filter,
    ];
  };

  const deleteFilter = () => {
    const { name } = state.editedFrom;
    app.savedFilters = app.savedFilters.filter((f) => f.name !== name);
    selectFilter(state, ALL_ACTIVITIES);
  };

  const filterSelect = select(
    {
      id: fieldId("filter-select"),
      class: "filter-select",
      onchange: (ev) => {
        selectFilter(state, ev.target.value);
        ev.target.value = state.filterSelection;
      },
    },
    () => {
      const { filterSelection, editedFrom } = state;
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
        app.savedFilters.length
          ? optgroup({ label: "Saved" }, app.savedFilters.map(toOption))
          : null,
        option({ value: "new" }, "New filter"),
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
    },
  );

  return div({ class: "form-row" }, [
    label({ for: fieldId("filter-select") }, "Activities"),
    filterSelect,
    div({ class: "activity-count-row" }, [
      span(
        {},
        () => state.activityCount && `${state.activityCount} activities`,
      ),
      span({ class: "__actions" }, [
        button(
          {
            type: "button",
            class: "modal-link",
            hidden: () => isCustom() || isAllActivities(),
            onclick: () => {
              state.filterFieldsExpanded = !state.filterFieldsExpanded;
            },
          },
          () => (state.filterFieldsExpanded ? "Hide" : "Edit"),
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
            hidden: () => isCustom() || !state.editedFrom?.saved,
            onclick: deleteFilter,
          },
          "Delete",
        ),
      ]),
    ]),
  ]);
}

function FilterFields(state, fieldId) {
  return div(
    {
      class: () =>
        state.filterFieldsExpanded ? "filter-fields --open" : "filter-fields",
      inert: () => !state.filterFieldsExpanded,
    },
    div({ class: "__inner" }, [
      div({ class: "form-row" }, [
        label({ for: fieldId("after") }, "Start Date"),
        input({
          type: "date",
          name: "after",
          id: fieldId("after"),
          value: () => state.after ?? "",
          oninput: (ev) => (state.after = ev.target.value),
        }),
      ]),

      div({ class: "form-row" }, [
        label({ for: fieldId("before") }, "End Date"),
        input({
          type: "date",
          name: "before",
          id: fieldId("before"),
          value: () => state.before ?? "",
          oninput: (ev) => (state.before = ev.target.value),
        }),
      ]),

      div({ class: "form-row --top" }, [
        label({ for: fieldId("filter") }, "Filter"),
        textarea({
          name: "filter",
          id: fieldId("filter"),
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
      ]),
    ]),
  );
}

function GradientRow({ state, editor }, fieldId) {
  const view = livewire.state({ copied: false });
  const hideCopied = debounce(() => {
    view.copied = false;
  }, 1500);
  const copyGradient = async () => {
    await navigator.clipboard.writeText(state.$stops);
    view.copied = true;
    hideCopied();
  };

  const savedName = () =>
    app.savedGradients.find((g) => g.gradient === state.gradient)?.name;

  const saveGradient = () => {
    const name = window.prompt("Save gradient as")?.trim();
    if (!name) return;
    app.savedGradients = [
      ...app.savedGradients.filter((g) => g.name !== name),
      { name, gradient: formatGradient(editor.stops) },
    ];
  };

  const deleteGradient = () => {
    app.savedGradients = app.savedGradients.filter(
      (g) => g.gradient !== state.gradient,
    );
  };

  // "blue-red" => "Blue/Red"
  const presetLabel = (name) =>
    name.replace(
      /(^|-)(.)/g,
      (_, separator, initial) => (separator && "/") + initial.toUpperCase(),
    );

  const presetSelect = select(
    {
      id: fieldId("preset-select"),
      onchange: (ev) => {
        const { value } = ev.target;
        const preset = gradientsByName[value];
        if (preset) {
          state.color = value;
          state.gradient = null;
        } else {
          state.gradient = value;
          state.color = null;
        }
        if (preset && app.layers.length === 1 && !app.basemapModified) {
          app.basemap = basemapForTheme(app.basemap, preset.theme);
        }
      },
    },
    () => [
      option(
        {
          value: "custom",
          disabled: true,
          hidden: true,
          selected: !state.color && !savedName(),
        },
        "Custom",
      ),
      ...BASEMAP_GROUPS.map(({ theme, label }) =>
        optgroup(
          { label },
          GRADIENT_PRESETS.filter((p) => p.theme === theme).map((p) =>
            option(
              { value: p.name, selected: p.name === state.color },
              presetLabel(p.name),
            ),
          ),
        ),
      ),
      app.savedGradients.length
        ? optgroup(
            { label: "Saved" },
            app.savedGradients.map((g) =>
              option(
                { value: g.gradient, selected: g.gradient === state.gradient },
                g.name,
              ),
            ),
          )
        : null,
    ],
  );

  return div({ class: "form-row" }, [
    div({ class: "field-label" }, [
      label({ for: fieldId("preset-select") }, "Gradient"),
      button(
        {
          type: "button",
          class: () => (view.copied ? "icon-button --copied" : "icon-button"),
          title: "Copy gradient",
          onclick: copyGradient,
        },
        unsafeHTML`
          <svg class="__copy" viewBox="0 0 16 16" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linejoin="round"><rect x="5.5" y="5.5" width="8" height="8" rx="1.5" /><path d="M10.5 3.5v-.5a1.5 1.5 0 0 0-1.5-1.5H4A1.5 1.5 0 0 0 2.5 3v5A1.5 1.5 0 0 0 4 9.5h.5" /></svg>
          <svg class="__check" viewBox="0 0 16 16" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round"><path d="M3 8.5l3 3 7-7" /></svg>`,
      ),
    ]),
    presetSelect,
    editor.element,
    button(
      {
        type: "button",
        class: "modal-link gradient-action",
        hidden: () => !!state.color,
        onclick: () => (savedName() ? deleteGradient() : saveGradient()),
      },
      () => (savedName() ? "Delete" : "Save"),
    ),
  ]);
}

function LayerTabs() {
  const view = livewire.state({ dragged: null, copied: false });
  const single = () => app.layers.length === 1;

  const hideCopied = debounce(() => {
    view.copied = false;
  }, 1500);
  const absoluteTileUrl = () =>
    window.location.origin + tileUrl(app.activeLayer).replace("{ratio}", "");

  const copyTileUrl = async () => {
    await navigator.clipboard.writeText(absoluteTileUrl());
    view.copied = true;
    hideCopied();
  };

  const addButton = button(
    {
      type: "button",
      class: "__add",
      title: "Add layer",
      hidden: () => app.layers.length >= MAX_LAYERS,
      onclick: () => {
        const layer = createLayer({ color: "glacier" });
        app.layers = [...app.layers, layer];
        app.activeLayer = layer;
      },
    },
    "+",
  );

  const shareTargets = [
    {
      name: "OpenStreetMap iD",
      href: (url) => {
        const { lng, lat } = map.getCenter();
        const zoom = (map.getZoom() + 1).toFixed(2);
        return `https://www.openstreetmap.org/edit?editor=id#map=${zoom}/${lat.toFixed(5)}/${lng.toFixed(5)}&background=custom:${encodeURIComponent(url)}`;
      },
    },
    {
      name: "JOSM",
      href: (url) =>
        `http://127.0.0.1:8111/imagery?${new URLSearchParams({ title: "Hotpot", type: "tms", url })}`,
    },
  ];

  const shareMenu = div({ class: "share-menu", popover: "auto" }, [
    ...shareTargets.map(({ name, href }) =>
      button(
        {
          type: "button",
          onclick: () => {
            window.open(href(absoluteTileUrl()), "_blank", "noopener");
            shareMenu.hidePopover();
          },
        },
        `Open in ${name}`,
      ),
    ),
    button(
      {
        type: "button",
        hidden: !navigator.share,
        onclick: () => navigator.share({ url: absoluteTileUrl() }),
      },
      "Share…",
    ),
    button(
      {
        type: "button",
        title: "XYZ tile URL for QGIS, JOSM, etc.",
        onclick: copyTileUrl,
      },
      () => (view.copied ? "Copied!" : "Copy tile URL"),
    ),
  ]);

  const shareButton = button(
    {
      type: "button",
      class: "__share",
      title: "Share the selected layer",
      hidden: !backend.tileUrl.startsWith("/"),
      popoverTargetElement: shareMenu,
    },
    unsafeHTML`<svg viewBox="0 0 16 16" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="M8 10V1.5M5 4.5l3-3 3 3" /><path d="M5.5 7H4a1.5 1.5 0 0 0-1.5 1.5v5A1.5 1.5 0 0 0 4 15h8a1.5 1.5 0 0 0 1.5-1.5v-5A1.5 1.5 0 0 0 12 7h-1.5" /></svg>`,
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
      const index = app.layers.filter((l, i) => {
        const rect = tabs.children[i].getBoundingClientRect();
        return l !== layer && rect.left + rect.width / 2 < ev.clientX;
      }).length;

      if (app.layers[index] !== layer)
        app.layers = app.layers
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

  const filterName = ({ filterSelection, editedFrom }) => {
    if (filterSelection === "custom") return "Custom";
    else if (filterSelection === ALL_ACTIVITIES) return "All activities";
    else return editedFrom.name;
  };

  return div({ class: "layer-tabs" }, () => [
    ...app.layers.map((layer) =>
      div(
        {
          class: () =>
            [
              "__tab tab",
              app.activeLayer === layer && "--active",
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
              title: () => (layer.state.visible ? "Hide layer" : "Show layer"),
              onclick: () => {
                layer.state.visible = !layer.state.visible;
              },
            },
            () =>
              unsafeHTML`<svg viewBox="0 0 16 16" width="12" height="12" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="M1.5 8S4 3.5 8 3.5 14.5 8 14.5 8 12 12.5 8 12.5 1.5 8 1.5 8z" /><circle cx="8" cy="8" r="2" />${layer.state.visible ? "" : '<path d="M2.5 2.5l11 11" />'}</svg>`,
          ),
          button(
            {
              type: "button",
              class: "__label",
              title: () => filterName(layer.state),
              onclick: () => {
                app.activeLayer = layer;
              },
            },
            () => filterName(layer.state),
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
    shareButton,
    shareMenu,
  ]);
}

function GlobalSettings() {
  return fieldset({}, [
    div({ class: "form-row" }, [
      label({ for: "basemap-select" }, "Base Map"),
      select(
        {
          name: "basemap",
          id: "basemap-select",
          oninput: (ev) => {
            app.basemapModified = true;
            app.basemap = ev.target.value;
          },
          value: () => app.basemap,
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
    ]),

    div({ class: "form-row", hidden: () => app.basemap !== "raster" }, [
      label({ for: "rasterUrl" }, "Raster URL"),
      input({
        name: "rasterUrl",
        id: "rasterUrl",
        placeholder: "https://tile.example.com/{z}/{x}/{y}.png",
        value: app.rasterUrl,
        oninput: debounce((ev) => (app.rasterUrl = ev.target.value)),
      }),
    ]),

    div({ class: "form-row" }, [
      label({ for: "resolution" }, "Resolution"),
      select(
        {
          name: "resolution",
          id: "resolution",
          value: app.resolution,
          oninput: (ev) => (app.resolution = ev.target.value),
        },
        [
          option({ value: "{ratio}" }, "Auto"),
          option({ value: "@small" }, "1x"),
          option({ value: "@1x" }, "2x"),
          option({ value: "@2x" }, "4x"),
        ],
      ),
    ]),
  ]);
}

function SettingsOverlay() {
  const layerTabs = LayerTabs();
  const globalSettings = GlobalSettings();

  const overlayClass = () => (app.settingsOpen ? "open" : null);

  return div({ id: "map-overlay", class: overlayClass }, [
    div({ class: "panel" }, [
      div({ class: "panel-header" }, [
        button(
          {
            type: "button",
            class: "panel-toggle",
            onclick: () => {
              app.settingsOpen = !app.settingsOpen;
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
      ]),

      div(
        {
          class: "panel-body",
          id: "settings-body",
          inert: () => !app.settingsOpen,
        },
        div({ class: "panel-body-inner" }, [
          form({ class: "settings" }, () => [
            layerTabs,
            ...app.layers.map((layer) => layer.pane),
            globalSettings,
          ]),

          div(
            { id: "warnings-container" },
            () => app.activeLayer.state.warnings,
          ),
        ]),
      ),
    ]),
  ]);
}

const map = new maplibregl.Map({
  container: "map",
  center: [0, 0],
  zoom: 3,
  minZoom: 1,
  hash: "map",
});

const hash = readUrlHash();
if (!basemapStyle(hash.app.basemap)) delete hash.app.basemap;

const app = livewire.state({
  resolution: "{ratio}",
  basemap: "dark",
  rasterUrl: null,
  ...hash.app,
  basemapModified: false,
  settingsOpen: false,
  savedFilters: loadSaved("saved-filters"),
  savedGradients: loadSaved("saved-gradients"),
  layers: [],
  activeLayer: null,

  $style: ({ basemap, rasterUrl }) => basemapStyle(basemap, rasterUrl),
});

// Set the style first: layers query it and GlobeControl reads its projection
bindMapLayers();

app.layers = hash.layers.map(createLayer);
app.activeLayer = app.layers[0];

const inspector = INSPECT_ENABLED
  ? new ActivityInspector(map, () =>
      app.activeLayer.state.visible ? app.activeLayer.state.$queryString : null,
    )
  : null;

document.body.append(SettingsOverlay());

map.addControl(new maplibregl.NavigationControl());
map.addControl(new maplibregl.GlobeControl());
map.addControl(
  new maplibregl.GeolocateControl({ fitBoundsOptions: { maxZoom: 10 } }),
);

UPLOADS_ENABLED && map.addControl(new UploadButton(), "top-right");
window.addEventListener("hotpot:uploaded", () => app.layers.forEach(setTiles));

const exportButton = RENDER_ENABLED
  ? new ExportButton(() => app.layers[0].state.$queryString)
  : null;
exportButton && map.addControl(exportButton, "top-right");

app
  .listen(["savedFilters"], ({ savedFilters, layers }) => {
    window.localStorage.setItem("saved-filters", JSON.stringify(savedFilters));
    layers.forEach((l) => syncFilterSelection(l.state));
  })
  .listen(["savedGradients"], ({ savedGradients }) => {
    window.localStorage.setItem(
      "saved-gradients",
      JSON.stringify(savedGradients),
    );
  })
  .listen(["layers"], ({ layers }) =>
    exportButton?.setDisabled(layers.length > 1),
  )
  .listen([...APP_KEYS, "layers"], writeUrlHash);

// On mobile, close settings panel on map click
map.getContainer().addEventListener(
  "click",
  (ev) => {
    if (!matchMedia("(pointer: coarse)").matches) return;
    if (!app.settingsOpen) return;
    if (!map.getCanvasContainer().contains(ev.target)) return;
    ev.stopPropagation();
    app.settingsOpen = false;
  },
  { capture: true },
);
