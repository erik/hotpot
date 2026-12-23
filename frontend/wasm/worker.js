import init, { WasmBinding } from "./pkg/hotpot.js";

const ready = init().then(() => WasmBinding.open("hotpot.sqlite3"));

const ops = {
  importActivity: (wb, { name, bytes }) =>
    wb.import_activity(name, new Uint8Array(bytes)),
  activityCount: (wb, query) => wb.activity_count(query),
  activityProperties: (wb) => wb.activity_properties(),
  gradientPresets: () => WasmBinding.gradient_presets(),
  renderTile: (wb, { z, x, y, query }) => wb.render_tile(z, x, y, query),
  inspectActivities: (wb, query) => wb.inspect_activities(query),
  renderView: (wb, query) => wb.render_view(query),
  exportDatabase: (wb) => wb.export_database(),
};

onmessage = async ({ data: { op, arg }, ports: [port] }) => {
  try {
    const res = ops[op](await ready, arg);
    port.postMessage({ res }, res?.buffer ? [res.buffer] : []);
  } catch (err) {
    port.postMessage({ err });
  }
};
