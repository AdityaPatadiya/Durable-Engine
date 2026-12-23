// Apply the shared preference before the dashboard or partner portal paints.
(() => {
  const root = document.documentElement;
  const key = "durable-theme";
  const system = matchMedia("(prefers-color-scheme: dark)");
  let preference;
  try {
    preference = localStorage.getItem(key);
  } catch {
    /* Use the system theme. */
  }

  function apply() {
    const dark =
      preference === "dark" || (preference !== "light" && system.matches);
    root.dataset.theme = dark ? "dark" : "light";
    const meta = document.querySelector('meta[name="theme-color"]');
    if (meta) meta.content = dark ? "#101719" : "#f7f8fa";
    const button = document.getElementById("theme-toggle");
    if (!button) return;
    button.title = dark ? "Switch to light mode" : "Switch to dark mode";
    button.setAttribute("aria-label", button.title);
    const symbol = dark
      ? '<circle cx="12" cy="12" r="4"/><path d="M12 2v2m0 16v2M2 12h2m16 0h2M5 5l1.5 1.5m11 11L19 19M5 19l1.5-1.5m11-11L19 5"/>'
      : '<path d="M21 13A9 9 0 1 1 11 3a7 7 0 0 0 10 10Z"/>';
    button.innerHTML =
      '<svg class="icon" viewBox="0 0 24 24" aria-hidden="true">' +
      symbol +
      "</svg>";
  }
  apply();
  system.addEventListener("change", apply);
  window.addEventListener("storage", (event) => {
    if (event.key !== key && event.key !== null) return;
    preference = event.newValue;
    apply();
  });
  document.addEventListener("DOMContentLoaded", () => {
    apply();
    document.getElementById("theme-toggle").onclick = () => {
      preference = root.dataset.theme === "dark" ? "light" : "dark";
      apply();
      try {
        localStorage.setItem(key, preference);
      } catch {
        /* Session only. */
      }
    };
  });
})();
