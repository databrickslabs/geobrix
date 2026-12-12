import React from "react";
import { createRoot } from "react-dom/client";
import "./styles/tokens.css";
import "./styles/hub.css";
import "./styles/diagrams.css";
import "./styles/shell.css";
import "./styles/map.css";
import "./styles/live.css";
import { App } from "./App";

createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>,
);
