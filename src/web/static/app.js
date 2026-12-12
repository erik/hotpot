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

function syncUrlHash(options) {
  const urlHashKeys = Object.keys(options).filter((k) => !k.startsWith("$"));
  options.listen(urlHashKeys, (state) => {
    setUrlHashParameters(
      Object.fromEntries(urlHashKeys.map((k) => [k, state[k]])),
    );
  });
}

function createOptions(params, gradientPresets, gradientsByName) {
  const stops = parseGradient(params.gradient);

  const color = stops
    ? null
    : (gradientsByName[params.color] ?? gradientPresets[0]).name;
  const gradient =
    stops && formatGradient(stops.toSorted((a, b) => a.value - b.value));

  return livewire.state({
    before: params.before ?? null,
    after: params.after ?? null,
    size: params.size ?? "512",
    basemap: params.basemap ?? "dark",
    filter: params.filter ?? null,
    rasterUrl: params.rasterUrl ?? null,
    color,
    gradient,

    $rasterUrl: ({ basemap, rasterUrl }) =>
      basemap === "raster"
        ? // Replace common template params from leaflet raster layers
          rasterUrl
            ?.replace("{r}", "@2x")
            .replace("{ext}", "png")
            .replace("{s}", "a")
        : null,

    $styleUrl: ({ basemap, $rasterUrl }) => basemapStyle(basemap, $rasterUrl),
    $stops: ({ color, gradient }) => gradient ?? gradientsByName[color].stops,
    $queryString: ({ before, after, filter, color, gradient }) =>
      encodeQueryString({ before, after, filter, color, gradient }),
    $tileUrl: ({ $queryString }) => "/tile/{z}/{x}/{y}{ratio}?" + $queryString,
  });
}

function createMap(container, options) {
  const map = new maplibregl.Map({
    container,
    center: [0, 0],
    hash: "map",
  });
  const inspector = INSPECT_ENABLED
    ? new ActivityInspector(map, options)
    : null;

  map.addControl(new maplibregl.NavigationControl());
  UPLOADS_ENABLED && map.addControl(new UploadButton(), "top-right");
  RENDER_ENABLED && map.addControl(new ExportButton(options), "top-right");

  const updateTileSource = () => {
    if (typeof map.getSource("hotpot") !== "undefined") {
      map.removeLayer("hotpot");
      map.removeSource("hotpot");
    }

    map
      .addSource("hotpot", {
        type: "raster",
        tiles: [options.$tileUrl],
        tileSize: +options.size,
        minzoom: 0,
        maxzoom: 16,
      })
      .addLayer({
        id: "hotpot",
        type: "raster",
        source: "hotpot",
      });

    inspector?.addLayers();
  };

  options.listen(["$styleUrl", "$tileUrl", "size"], ({ $styleUrl }) => {
    map.setStyle($styleUrl);
    map.once("styledata", updateTileSource);
  });
}

function renderSettingsOverlay(options, gradientPresets, gradientsByName) {
  const ui = livewire.state({
    settingsOpen: false,
    activityCount: null,
    warnings: null,
    copied: null,
    basemapModified: false,
  });
  const resetCopied = debounce(() => (ui.copied = null), 1500);
  ui.listen(["copied"], ({ copied }) => copied && resetCopied());
  watchActivityCount(options, ui);

  return div({ id: "map-overlay" }, [
    div({ class: "panel" }, [
      panelHeader(ui),
      div(
        {
          class: "panel-body",
          id: "settings-body",
          inert: () => !ui.settingsOpen,
        },
        div({ class: "panel-body-inner" }, [
          form({ class: "settings" }, [
            fieldset({}, [
              dateRow(options, "after", "Start Date"),
              dateRow(options, "before", "End Date"),
              filterRow(options, ui),
            ]),
            fieldset({}, [
              gradientRow(options, ui, gradientPresets, gradientsByName),
              basemapRow(options, ui),
              rasterUrlRow(options),
              tileSizeRow(options),
              tileUrlRow(options, ui),
            ]),
          ]),
          div({ id: "warnings-container" }, () => ui.warnings),
        ]),
      ),
    ]),
  ]);
}

function watchActivityCount(options, ui) {
  options.listen(["$queryString"], async ({ $queryString }) => {
    const [status, text] = await fetch(`/api/activity-count?${$queryString}`)
      .then(async (res) => [res.status, await res.text()])
      .catch((err) => [500, err.toString()]);

    if (status < 300) {
      ui.activityCount = text;
      ui.warnings = null;
    } else {
      ui.warnings = text;
    }
  });
}

function panelHeader(ui) {
  return div({ class: "panel-header" }, [
    button(
      {
        type: "button",
        class: "panel-toggle",
        "aria-expanded": () => String(ui.settingsOpen),
        "aria-controls": "settings-body",
        onclick: () => {
          ui.settingsOpen = !ui.settingsOpen;
        },
      },
      [
        unsafeHTML`<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M12.22 2h-.44a2 2 0 0 0-2 2v.18a2 2 0 0 1-1 1.73l-.43.25a2 2 0 0 1-2 0l-.15-.08a2 2 0 0 0-2.73.73l-.22.38a2 2 0 0 0 .73 2.73l.15.1a2 2 0 0 1 1 1.72v.51a2 2 0 0 1-1 1.74l-.15.09a2 2 0 0 0-.73 2.73l.22.38a2 2 0 0 0 2.73.73l.15-.08a2 2 0 0 1 2 0l.43.25a2 2 0 0 1 1 1.73V20a2 2 0 0 0 2 2h.44a2 2 0 0 0 2-2v-.18a2 2 0 0 1 1-1.73l.43-.25a2 2 0 0 1 2 0l.15.08a2 2 0 0 0 2.73-.73l.22-.39a2 2 0 0 0-.73-2.73l-.15-.08a2 2 0 0 1-1-1.74v-.5a2 2 0 0 1 1-1.74l.15-.09a2 2 0 0 0 .73-2.73l-.22-.38a2 2 0 0 0-2.73-.73l-.15.08a2 2 0 0 1-2 0l-.43-.25a2 2 0 0 1-1-1.73V4a2 2 0 0 0-2-2z" /><circle cx="12" cy="12" r="3" /></svg>`,
        span({ class: "panel-title" }, "Settings"),
      ],
    ),
    span(
      {
        id: "help-modal-link",
        class: "modal-link",
        onclick: () => createHelpModal(),
      },
      "Help",
    ),
  ]);
}

function dateRow(options, key, text) {
  return div({ class: "form-row" }, [
    label({ for: key }, text),
    input({
      type: "date",
      name: key,
      id: key,
      value: options[key],
      oninput: (ev) => (options[key] = ev.target.value),
    }),
  ]);
}

function filterRow(options, ui) {
  return div({ class: "form-row --top" }, [
    label({ for: "filter" }, "Filter"),
    textarea({
      name: "filter",
      id: "filter",
      placeholder: "e.g. elevation_gain > 1000",
      value: options.filter,
      oninput: debounce((ev) => (options.filter = ev.target.value)),
    }),
    div({ class: "activity-count-row" }, [
      span({}, () => ui.activityCount && `${ui.activityCount} activities`),
      span(
        {
          class: "modal-link",
          onclick: () => createPropertyModal(ACTIVITY_PROPERTIES),
        },
        "Properties",
      ),
    ]),
  ]);
}

function gradientRow(options, ui, gradientPresets, gradientsByName) {
  const editor = new GradientEditor((gradient) => {
    options.gradient = gradient;
    options.color = null;
  });
  options.listen(["$stops"], ({ $stops }) => editor.setValue($stops));

  const onPresetChange = (ev) => {
    options.color = ev.target.value;
    options.gradient = null;
    if (!ui.basemapModified) {
      const { theme } = gradientsByName[options.color];
      options.basemap = basemapForTheme(options.basemap, theme);
    }
  };

  const copyGradient = async () => {
    await navigator.clipboard.writeText(options.$stops);
    ui.copied = "gradient";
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
      label({ for: "preset-select" }, "Gradient"),
      button(
        {
          type: "button",
          class: () =>
            ui.copied === "gradient" ? "icon-button --copied" : "icon-button",
          title: "Copy gradient",
          "aria-label": "Copy gradient",
          onclick: copyGradient,
        },
        unsafeHTML`
          <svg class="__copy" viewBox="0 0 16 16" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linejoin="round"><rect x="5.5" y="5.5" width="8" height="8" rx="1.5" /><path d="M10.5 3.5v-.5a1.5 1.5 0 0 0-1.5-1.5H4A1.5 1.5 0 0 0 2.5 3v5A1.5 1.5 0 0 0 4 9.5h.5" /></svg>
          <svg class="__check" viewBox="0 0 16 16" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round"><path d="M3 8.5l3 3 7-7" /></svg>`,
      ),
    ]),
    select(
      {
        id: "preset-select",
        onchange: onPresetChange,
        value: () => options.color ?? "custom",
      },
      [
        option({ value: "custom", disabled: true, hidden: true }, "Custom"),
        ...BASEMAP_GROUPS.map(({ theme, label }) =>
          optgroup(
            { label },
            gradientPresets
              .filter((p) => p.theme === theme)
              .map((p) => option({ value: p.name }, presetLabel(p.name))),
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

function tileUrlRow(options, ui) {
  const copyTileUrl = async () => {
    const url = window.location.origin + options.$tileUrl;
    if (navigator.share) {
      await navigator.share({ url });
    } else {
      await navigator.clipboard.writeText(url);
    }
    ui.copied = "tileUrl";
  };

  return div({ class: "form-row" }, [
    label({}, "Tile URL"),
    div({ id: "tile-url", title: "Click to copy", onclick: copyTileUrl }, () =>
      ui.copied === "tileUrl" ? "Copied!" : options.$tileUrl,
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
const options = createOptions(
  getUrlHashParameters(),
  GRADIENT_PRESETS,
  gradientsByName,
);

createMap("map", options);
syncUrlHash(options);

document.body.append(
  renderSettingsOverlay(options, GRADIENT_PRESETS, gradientsByName),
);
