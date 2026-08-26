// Application entry point (loaded by index.html as /src/main.tsx).

import React from "react";
import ReactDOM from "react-dom/client";

import App from "./App";
import "./index.css";

const rootEl = document.getElementById("root");
if (!rootEl) throw new Error("missing #root element in index.html");

ReactDOM.createRoot(rootEl).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>,
);
