const runtime = "https://cdn.jsdelivr.net/pyodide/v0.27.7/full/";

async function fetchAsset(name) {
  const response = await fetch(new URL(name, self.location.href));
  if (!response.ok) throw new Error(`Could not load ${name}`);
  return response;
}

async function start() {
  importScripts(runtime + "pyodide.js");
  const [python, engine, adapter] = await Promise.all([
    loadPyodide({ indexURL: runtime }),
    fetchAsset("engine.zip").then(response => response.arrayBuffer()),
    fetchAsset("playground.py").then(response => response.text()),
  ]);
  python.unpackArchive(engine, "zip");
  python.runPython(adapter);
  return python.globals.get("dispatch");
}

const dispatch = start();
dispatch.then(() => self.postMessage({ ready: true }), () => {
  self.postMessage({ fatal: true });
});

self.onmessage = async ({ data }) => {
  try {
    const run = await dispatch;
    const result = JSON.parse(run(JSON.stringify(data)));
    self.postMessage({ result });
  } catch {
    self.postMessage({ result: { error: "The operation could not be completed." } });
  }
};
