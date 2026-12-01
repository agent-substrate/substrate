// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

(function () {
  "use strict";

  // Exactly one resource page is visible at a time: the one holding the
  // element the URL hash names. A hash outside every page keeps the visible
  // page, or shows the first one on load. Messages and enums belong to the
  // gRPC API, so they show under its pages only, and a hash naming one leaves
  // a Kubernetes resource's page for the first page, which is a gRPC
  // resource's.
  var resourcePages = document.querySelectorAll(".resource-page");
  var protoTypes = document.querySelectorAll(".proto-types");

  function isK8sPage(page) {
    return page.classList.contains("k8s-page");
  }

  // findTarget returns the element the URL hash names. A field missing from
  // this version of the API, such as after switching versions, falls back to
  // the nearest element up its dotted path that exists.
  function findTarget() {
    var id = window.location.hash.slice(1);
    while (id) {
      var el = document.getElementById(id);
      if (el) {
        return el;
      }
      var dot = id.lastIndexOf(".");
      id = dot < 0 ? "" : id.slice(0, dot);
    }
    return null;
  }

  // markTarget highlights the element the URL hash names exactly, not one
  // findTarget fell back to.
  function markTarget(target) {
    document.querySelectorAll(".is-target").forEach(function (el) {
      el.classList.remove("is-target");
    });
    if (target && "#" + target.id === window.location.hash) {
      target.classList.add("is-target");
    }
  }

  function showResourceRoute() {
    var target = findTarget();
    markTarget(target);
    var active = target ? target.closest(".resource-page") : null;
    if (!active) {
      active = document.querySelector(".resource-page:not([hidden])") || resourcePages[0];
      if (target && target.closest(".proto-types") && isK8sPage(active)) {
        active = resourcePages[0];
      }
    }

    resourcePages.forEach(function (page) {
      page.hidden = page !== active;
    });
    protoTypes.forEach(function (section) {
      section.hidden = isK8sPage(active);
    });
    document.querySelectorAll(".as-sb__tree-link").forEach(function (link) {
      link.classList.toggle("is-active", link.getAttribute("href") === "#" + active.id);
    });

    // Open every collapsed field list around the target.
    if (target) {
      for (var c = target.closest(".attr-children[hidden]"); c; c = c.parentElement.closest(".attr-children[hidden]")) {
        setExpanded(document.querySelector('.expand-toggle[aria-controls="' + c.id + '"]'), true);
      }
    }

    // The browser's own fragment scroll misses a target that was hidden
    // until the lines above. Jump without the page's smooth scrolling, which
    // the content swap above would cut short. A resource page opens from the
    // top of the document, with the site header and search box in view.
    if (target === active) {
      window.scrollTo({ top: 0, behavior: "instant" });
    } else if (target) {
      target.scrollIntoView({ block: "start", behavior: "instant" });
    }
  }

  window.addEventListener("hashchange", showResourceRoute);
  showResourceRoute();

  // Each "Show fields" toggle reveals the .attr-children block its
  // aria-controls names.
  function setExpanded(btn, open) {
    btn.setAttribute("aria-expanded", String(open));
    document.getElementById(btn.getAttribute("aria-controls")).hidden = !open;
    btn.querySelector(".sign").textContent = open ? "−" : "+";
    btn.lastChild.textContent = " " + (open ? "Hide fields" : "Show fields");
  }

  document.querySelectorAll(".expand-toggle").forEach(function (btn) {
    btn.addEventListener("click", function () {
      setExpanded(btn, btn.getAttribute("aria-expanded") !== "true");
    });
  });

  // A permalink click updates the URL without the browser's fragment scroll,
  // so the row stays where the reader clicked it. pushState fires no
  // hashchange, so mark the new target here.
  document.addEventListener("click", function (ev) {
    var link = ev.target.closest(".anchor-link");
    if (!link || ev.button !== 0 || ev.metaKey || ev.ctrlKey || ev.shiftKey || ev.altKey) {
      return;
    }
    ev.preventDefault();
    if (link.getAttribute("href") !== window.location.hash) {
      history.pushState(null, "", link.getAttribute("href"));
    }
    markTarget(findTarget());
  });

  var apiref = document.querySelector(".apiref");
  var previewToggle = document.getElementById("apiref-show-preview");
  var index = JSON.parse(document.getElementById("apitool-index").textContent);
  var input = document.getElementById("apiref-search");
  var results = document.getElementById("apiref-search-results");

  var KIND_LABELS = {
    "resource": "Resources",
    "method": "Methods",
    "message": "Messages",
    "field": "Fields",
    "enum": "Enums",
    "enum value": "Enum values"
  };
  var KIND_ORDER = ["resource", "method", "message", "field", "enum", "enum value"];
  var MAX_RESULTS = 40;

  var activeIndex = -1;

  function showPreview() {
    return !previewToggle || previewToggle.checked;
  }

  if (previewToggle && apiref) {
    apiref.classList.toggle("hide-preview", !previewToggle.checked);
    previewToggle.addEventListener("change", function () {
      apiref.classList.toggle("hide-preview", !previewToggle.checked);
      if (input.value.trim()) {
        render(search(input.value));
      }
    });
  }

  function matches(entry, query) {
    if (entry.preview && !showPreview()) {
      return false;
    }
    return entry.name.toLowerCase().indexOf(query) !== -1 ||
      entry.fullName.toLowerCase().indexOf(query) !== -1;
  }

  function search(query) {
    query = query.trim().toLowerCase();
    if (!query) {
      return [];
    }
    // Sort before capping, so a broad query still lists the resources that
    // come late in the index, such as Kubernetes resources.
    var out = index.filter(function (entry) {
      return matches(entry, query);
    });
    out.sort(function (a, b) {
      return KIND_ORDER.indexOf(a.kind) - KIND_ORDER.indexOf(b.kind);
    });
    return out.slice(0, MAX_RESULTS);
  }

  function render(entries) {
    results.innerHTML = "";
    activeIndex = -1;

    if (entries.length === 0) {
      var empty = document.createElement("div");
      empty.className = "empty";
      empty.textContent = "No matches";
      results.appendChild(empty);
      results.hidden = false;
      return;
    }

    var byKind = {};
    entries.forEach(function (e) {
      (byKind[e.kind] = byKind[e.kind] || []).push(e);
    });

    KIND_ORDER.forEach(function (kind) {
      var group = byKind[kind];
      if (!group || group.length === 0) {
        return;
      }
      var label = document.createElement("div");
      label.className = "group-label";
      label.textContent = KIND_LABELS[kind] || kind;
      results.appendChild(label);

      group.forEach(function (entry) {
        var row = document.createElement("div");
        row.className = "result";
        row.dataset.anchor = entry.anchor;

        var name = document.createElement("span");
        name.className = "mono";
        name.textContent = entry.name;
        row.appendChild(name);

        var full = document.createElement("span");
        full.className = "full-name mono";
        full.textContent = entry.fullName;
        full.title = entry.fullName;
        row.appendChild(full);

        row.addEventListener("mousedown", function (ev) {
          // mousedown, not click: fires before the input's blur handler
          // would otherwise hide the dropdown first.
          ev.preventDefault();
          navigate(entry.anchor);
        });

        results.appendChild(row);
      });
    });

    results.hidden = false;
  }

  function navigate(anchor) {
    results.hidden = true;
    if (!document.getElementById(anchor)) {
      return;
    }
    if (window.location.hash === "#" + anchor) {
      // No hashchange fires, but the reader may have collapsed the field
      // since.
      showResourceRoute();
    } else {
      window.location.hash = anchor;
    }
  }

  function setActive(i) {
    var rows = results.querySelectorAll(".result");
    if (activeIndex >= 0 && rows[activeIndex]) {
      rows[activeIndex].classList.remove("active");
    }
    activeIndex = i;
    if (activeIndex >= 0 && rows[activeIndex]) {
      rows[activeIndex].classList.add("active");
      rows[activeIndex].scrollIntoView({ block: "nearest" });
    }
  }

  input.addEventListener("input", function () {
    if (!input.value.trim()) {
      results.innerHTML = "";
      results.hidden = true;
      return;
    }
    render(search(input.value));
  });

  input.addEventListener("keydown", function (ev) {
    var rows = results.querySelectorAll(".result");
    if (ev.key === "ArrowDown") {
      ev.preventDefault();
      if (rows.length > 0) {
        setActive((activeIndex + 1) % rows.length);
      }
    } else if (ev.key === "ArrowUp") {
      ev.preventDefault();
      if (rows.length > 0) {
        setActive((activeIndex - 1 + rows.length) % rows.length);
      }
    } else if (ev.key === "Enter") {
      var row = rows[Math.max(activeIndex, 0)];
      if (row) {
        navigate(row.dataset.anchor);
      }
    } else if (ev.key === "Escape") {
      results.hidden = true;
      input.blur();
    }
  });

  input.addEventListener("focus", function () {
    if (results.querySelector(".result")) {
      results.hidden = false;
    }
  });

  document.addEventListener("click", function (ev) {
    if (ev.target !== input && !results.contains(ev.target)) {
      results.hidden = true;
    }
  });
})();
