const spec = await (await fetch("http://127.0.0.1:18001/openapi.json")).json();
for (const [path, methods] of Object.entries(spec.paths))
  console.log(Object.keys(methods).join(" "), path);
for (const path of [
  "/replay/orders",
  "/replay/sessions",
  "/replay/sessions/{session_id}/orders",
  "/distribution/orders",
]) {
  if (!spec.paths["/api/v1" + path]?.post) {
    console.error("Thiếu POST " + path);
    process.exitCode = 1;
  }
}
