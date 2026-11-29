"use strict";

(function () {
  const chart = document.querySelector("svg.trend-chart");
  if (!chart) {
    return;
  }
  const line = chart.querySelector(".trend-line");
  const bounds = {
    left: Number(chart.dataset.left),
    right: Number(chart.dataset.right),
    top: Number(chart.dataset.top),
    bottom: Number(chart.dataset.bottom),
  };
  const counts = chart.dataset.counts.split(",").map(Number);

  function redraw() {
    const peak = Math.max(1, ...counts);
    const step = counts.length > 1 ? (bounds.right - bounds.left) / (counts.length - 1) : 0;
    const points = counts.map((count, index) => {
      const x = bounds.left + step * index;
      const y = bounds.bottom - (count / peak) * (bounds.bottom - bounds.top);
      return x.toFixed(1) + "," + y.toFixed(1);
    });
    line.setAttribute("points", points.join(" "));
  }

  document.addEventListener("radar:signal", () => {
    counts[counts.length - 1] += 1;
    redraw();
  });
})();
