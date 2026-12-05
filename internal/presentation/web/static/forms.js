"use strict";

(function () {
  const statusSelector = "[data-form-status]";

  function readCSRFToken() {
    const meta = document.querySelector('meta[name="csrf-token"]');
    return meta ? meta.content : "";
  }

  function readValue(field) {
    if (field.type === "checkbox") {
      return field.checked;
    }
    if (field.hasAttribute("data-list")) {
      const items = field.value.split(",").map((item) => item.trim()).filter(Boolean);
      return items.length > 0 ? items : undefined;
    }
    return field.value === "" ? undefined : field.value;
  }

  function assign(target, path, value) {
    const keys = path.split(".");
    const last = keys.pop();
    let node = target;
    for (const key of keys) {
      node[key] = node[key] || {};
      node = node[key];
    }
    node[last] = value;
  }

  function buildBody(form) {
    const body = {};
    for (const field of form.elements) {
      const value = field.name ? readValue(field) : undefined;
      if (value !== undefined) {
        assign(body, field.name, value);
      }
    }
    return body;
  }

  function buildRequest(form, method) {
    const headers = { "Accept": "application/json", "X-CSRF-Token": readCSRFToken() };
    const request = { method: method, headers: headers, credentials: "same-origin" };
    if (method !== "DELETE") {
      headers["Content-Type"] = "application/json";
      request.body = JSON.stringify(buildBody(form));
    }
    if (method === "POST") {
      headers["Idempotency-Key"] = crypto.randomUUID();
    }
    return request;
  }

  function report(form, message) {
    const status = form.querySelector(statusSelector);
    if (status) {
      status.textContent = message;
    }
  }

  async function submit(form) {
    const response = await fetch(form.dataset.api, buildRequest(form, form.dataset.method || "POST"));
    const payload = response.status === 204 ? {} : await response.json();
    if (!response.ok) {
      report(form, payload.detail || payload.title || "Request failed.");
      return;
    }
    const shownOnce = payload.secret || payload.token;
    if (shownOnce) {
      report(form, "Copy it now, it is shown only once: " + shownOnce);
      return;
    }
    window.location.assign(form.dataset.redirect || window.location.href);
  }

  document.addEventListener("submit", (event) => {
    const form = event.target;
    if (!(form instanceof HTMLFormElement) || !form.dataset.api) {
      return;
    }
    event.preventDefault();
    submit(form).catch(() => report(form, "Network error, try again."));
  });
})();
