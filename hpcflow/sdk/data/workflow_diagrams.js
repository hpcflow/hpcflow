/* Keep a diagram's rows and dependency paths aligned as input panels expand. */
(() => {
  const svg = document.getElementById("__WORKFLOW_ROOT__");
  if (!svg || svg.dataset.interactive) return;
  svg.dataset.interactive = "true";
  const tasks = [...svg.querySelectorAll(".diagram-task")];
  const initialViewBox = svg.getAttribute("viewBox").split(/\s+/).map(Number);
  const geometry = [...svg.querySelectorAll("[y], [y1], [y2], [cy], path[d]")]
    .filter(node => !node.closest("defs, .task-inputs"))
    .map(node => ({node, attrs: Object.fromEntries(
      ["y", "y1", "y2", "cy", "height", "d"].filter(key => node.hasAttribute(key))
        .map(key => [key, node.getAttribute(key)]))}));

  function layout() {
    const expanded = tasks.filter(task => task.classList.contains("is-expanded"));
    const shift = y => expanded.reduce((sum, task) =>
      sum + (y > Number(task.dataset.rowY) + 60 ? Number(task.dataset.panelHeight) : 0), 0);
    const mapY = y => Number(y) + shift(Number(y));
    // Renderer paths use absolute M, H, V and C commands only.
    function pathData(data) {
      let command = "", index = 0;
      return data.replace(/[MHVC]|-?\d+(?:\.\d+)?(?:e[+-]?\d+)?/gi, token => {
        if (/^[MHVC]$/i.test(token)) { command = token; index = 0; return token; }
        const isY = command === "V" || ((command === "M" || command === "C") && index % 2 === 1);
        index++;
        return isY ? String(mapY(token)) : token;
      });
    }
    for (const {node, attrs} of geometry) {
      for (const key of ["y", "y1", "y2", "cy"]) {
        if (key in attrs) node.setAttribute(key, mapY(attrs[key]));
      }
      if ("height" in attrs && "y" in attrs) {
        const y = Number(attrs.y), height = Number(attrs.height);
        node.setAttribute("height", mapY(y + height) - mapY(y));
      }
      if ("d" in attrs) node.setAttribute("d", expanded.length ? pathData(attrs.d) : attrs.d);
    }
    for (const task of tasks) {
      const open = task.classList.contains("is-expanded");
      const background = task.querySelector(".task-highlight");
      background.setAttribute("height", 104 + (open ? Number(task.dataset.panelHeight) : 0));
      background.setAttribute("aria-expanded", String(open));
      task.querySelector(".inputs-chevron").textContent = open ? "⌄" : "›";
      const cue = svg.querySelector(`.task-background[data-task-index="${task.dataset.taskIndex}"]`);
      cue.classList.toggle("is-expanded", open);
      cue.setAttribute("height", background.getAttribute("height"));
      const panel = task.querySelector(".task-inputs");
      panel.setAttribute("aria-hidden", String(!open));
      panel.setAttribute("transform", `translate(0 ${shift(Number(task.dataset.rowY))})`);
    }
    const total = expanded.reduce((sum, task) => sum + Number(task.dataset.panelHeight), 0);
    svg.setAttribute("viewBox", [...initialViewBox.slice(0, 3), initialViewBox[3] + total].join(" "));
    // Extend the white canvas behind the expanded diagram.
    svg.querySelector(":scope > rect").setAttribute("height", initialViewBox[3] + total);
  }
  for (const task of tasks) {
    function toggle() { task.classList.toggle("is-expanded"); layout(); }
    task.addEventListener("click", event => {
      if (event.target.closest("a")) return;
      toggle();
    });
    task.querySelector(".task-highlight").addEventListener("keydown", event => {
      if (event.key === "Enter" || event.key === " ") {
        event.preventDefault(); toggle();
      }
    });
  }
})();
