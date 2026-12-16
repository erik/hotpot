import init, { Hotpot } from "./pkg/hotpot.js";

const ready = init().then(() => Hotpot.open("hotpot.sqlite3"));

const ops = {
  import: (hp, { name, bytes }) => hp.import(name, new Uint8Array(bytes)),
  count: (hp, query) => hp.activity_count(query),
  properties: (hp) => hp.properties(),
  gradientPresets: () => Hotpot.gradient_presets(),
  tile: (hp, { z, x, y, query }) => hp.tile(z, x, y, query),
  inspect: (hp, { lng, lat, radius, zoom, query }) =>
    hp.inspect(lng, lat, radius, zoom, query),
  render: (hp, { bounds, width, height, query }) =>
    hp.render(bounds, width, height, query),
  export: (hp) => hp.export(),
};

onmessage = async ({ data: { id, op, arg } }) => {
  try {
    const res = ops[op](await ready, arg);
    postMessage({ id, res }, res?.buffer ? [res.buffer] : []);
  } catch (err) {
    postMessage({ id, err: String(err) });
  }
};
