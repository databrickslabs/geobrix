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
import { App } from "./App";
import { installRecordedFetch } from "./recording";

// In recorded mode every call to /api names the recording; installed before anything fetches.
installRecordedFetch();

createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>,
);
