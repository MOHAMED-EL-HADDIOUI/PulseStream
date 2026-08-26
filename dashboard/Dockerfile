# syntax=docker/dockerfile:1
# PulseStream dashboard image.
# Build: node:20-alpine -> npm ci -> vite build
# Serve: nginx:alpine on the unprivileged port 3000, running as the built-in
# `nginx` user (uid 101). Compose publishes ${DASHBOARD_PORT:-3000}:3000
# (docs/DATA_CONTRACTS.md section 11); the k8s dashboard-deployment Service
# targets the same port.

# ---- Build stage ----
FROM node:20-alpine AS build
WORKDIR /app

# Install dependencies first (layer cache). Requires a committed
# package-lock.json (run npm install once locally to generate it).
COPY package.json package-lock.json ./
RUN npm ci

COPY . .
RUN npm run build

# ---- Runtime stage (non-root) ----
FROM nginx:alpine

# SPA routing: every route falls back to /index.html. Installed as a
# template so the stock entrypoint drops it into conf.d/ as-is.
COPY default.conf /etc/nginx/templates/default.conf.template
COPY --from=build /app/dist /usr/share/nginx/html

# Non-root hardening: let the built-in `nginx` user own the writable runtime
# paths (page cache, logs, pid file under /run -- /var/run is a symlink).
RUN chown -R nginx:nginx /var/cache/nginx /var/log/nginx /run \
    && touch /run/nginx.pid \
    && chown nginx:nginx /run/nginx.pid

EXPOSE 3000
HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
    CMD wget -q --spider http://127.0.0.1:3000/ || exit 1
USER nginx
CMD ["nginx", "-g", "daemon off;"]
