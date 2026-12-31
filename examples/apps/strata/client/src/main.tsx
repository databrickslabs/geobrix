import React from "react";
import { createRoot } from "react-dom/client";
import "./styles/tokens.css";
import "./styles/hub.css";
import "./styles/diagrams.css";
import "./styles/shell.css";
import "./styles/map.css";
import "./styles/live.css";
import "./styles/sheet.css";
import "./styles/tip.css";
import "./styles/scale.css";
import "./styles/scenario.css";
import "./styles/sources.css";
import "./styles/cache.css";
import "./styles/engines.css";
import { App } from "./App";
import { acts, explainers } from "./data";
import { applyRoadmap, loadRoadmap } from "./private/roadmap";
import { installRecordedFetch } from "./recording";
import { loadFlightYears } from "./map/flightSeries";

// The private content is asked for with the browser's own fetch: it is never part of a recording, so a recording has no answer for it.
const plainFetch = window.fetch.bind(window);

// In recorded mode every call to /api names the recording; installed before anything fetches.
installRecordedFetch();

// The optional private roadmap adds a step before the first render (the script is read once, at the start); without it nothing is added.
// The flights of the timelapse are the steps of the series root, read once with the roadmap; without a root the page keeps the flights it starts with.
void Promise.all([loadRoadmap(plainFetch), loadFlightYears(plainFetch)]).then(([file]) => {
  applyRoadmap(acts, explainers, file);
  createRoot(document.getElementById("root")!).render(
    <React.StrictMode>
      <App />
    </React.StrictMode>,
  );
});
