"use strict";

(function () {
  const list = document.getElementById("feed");
  if (!list || !list.dataset.watchId) {
    return;
  }
  const minimumDelay = 1000;
  const maximumDelay = 30000;
  let delay = minimumDelay;

  function appendText(parent, tag, className, text) {
    const element = document.createElement(tag);
    element.className = className;
    element.textContent = text;
    parent.append(element);
  }

  function render(signal) {
    const item = document.createElement("li");
    item.className = "signal";
    const meta = [signal.source, signal.published_at, signal.sentiment].filter(Boolean).join(" · ");
    appendText(item, "p", "signal-meta", meta);
    appendText(item, "p", "signal-text", signal.text || "");
    const empty = list.querySelector(".empty");
    if (empty) {
      empty.remove();
    }
    list.prepend(item);
  }

  function connect() {
    const scheme = window.location.protocol === "https:" ? "wss:" : "ws:";
    const address = scheme + "//" + window.location.host + "/v1/live?watch_id=" + encodeURIComponent(list.dataset.watchId);
    const socket = new WebSocket(address);
    socket.addEventListener("open", () => {
      delay = minimumDelay;
    });
    socket.addEventListener("message", (event) => {
      const signal = JSON.parse(event.data);
      render(signal);
      document.dispatchEvent(new CustomEvent("radar:signal", { detail: signal }));
    });
    socket.addEventListener("close", () => {
      window.setTimeout(connect, delay);
      delay = Math.min(delay * 2, maximumDelay);
    });
  }

  connect();
})();
