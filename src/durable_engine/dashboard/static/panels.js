// Both splitters keep their preferred widths when a smaller viewport limits the layout.
function read(key) {
  try {
    return localStorage.getItem(key);
  } catch {
    return null;
  }
}
function save(key, value) {
  try {
    localStorage.setItem(key, value);
  } catch {
    /* This tab still uses the setting. */
  }
}

export function resizePanel(
  handle,
  { key, panel, direction, initial, min, maximum },
) {
  const property = "--" + key;
  let preferred = Number(read(key)) || initial;
  const limit = (width) =>
    Math.round(Math.max(min, Math.min(width, maximum())));
  const update = () => {
    const width = limit(preferred);
    panel.parentElement.style.setProperty(property, width + "px");
    handle.setAttribute("aria-valuemin", min);
    handle.setAttribute("aria-valuemax", maximum());
    handle.setAttribute("aria-valuenow", width);
    handle.setAttribute("aria-valuetext", width + " pixels");
  };
  const change = (width) => {
    preferred = limit(width);
    update();
  };
  update();
  const observer = new ResizeObserver(update);
  observer.observe(panel.parentElement);

  handle.ondblclick = () => {
    change(initial);
    save(key, preferred);
  };
  handle.onkeydown = (event) => {
    const width = panel.offsetWidth;
    const step = direction * (event.shiftKey ? 32 : 8);
    const actions = {
      ArrowLeft: width - step,
      ArrowRight: width + step,
      Home: min,
      End: maximum(),
      Enter: initial,
    };
    if (!Object.hasOwn(actions, event.key)) return;
    event.preventDefault();
    change(actions[event.key]);
    save(key, preferred);
  };
  handle.onpointerdown = (event) => {
    if (!event.isPrimary || event.button !== 0) return;
    event.preventDefault();
    const start = panel.offsetWidth;
    handle.setPointerCapture(event.pointerId);
    handle.classList.add("resizing");
    handle.onpointermove = (move) => {
      if (move.pointerId === event.pointerId)
        change(start + direction * (move.clientX - event.clientX));
    };
    handle.onlostpointercapture = () => {
      handle.classList.remove("resizing");
      handle.onpointermove = null;
      save(key, preferred);
    };
  };
  return () => observer.disconnect();
}

export function initSidebar() {
  const sidebar = document.querySelector(".sidebar");
  const toggle = document.querySelector("#sidebar-toggle");
  const compact = "sidebar-compact";
  const setCompact = (value) => {
    sidebar.parentElement.classList.toggle(compact, value);
    toggle.setAttribute("aria-expanded", String(!value));
    toggle.title = value ? "Expand sidebar" : "Collapse sidebar";
    toggle.setAttribute("aria-label", toggle.title);
  };
  setCompact(read(compact) === "true");
  toggle.onclick = () => {
    const value = !sidebar.parentElement.classList.contains(compact);
    setCompact(value);
    save(compact, value);
  };
  sidebar.querySelectorAll(".nav-link").forEach((link) => {
    link.title = link.textContent.replace(/\d+$/, "").trim();
  });
  resizePanel(document.querySelector("#sidebar-resizer"), {
    key: "sidebar-width",
    panel: sidebar,
    direction: 1,
    initial: 246,
    min: 218,
    maximum: () =>
      Math.max(218, Math.min(380, document.documentElement.clientWidth - 680)),
  });
}
