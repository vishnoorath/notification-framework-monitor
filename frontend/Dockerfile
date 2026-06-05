# --------- build stage ---------
FROM node:20-alpine AS build
WORKDIR /app

# Restore deps against lockfile only, so source edits don't bust the cache.
COPY package.json package-lock.json ./
RUN npm ci

COPY . .
RUN npm run build

# --------- runtime stage ---------
FROM nginx:alpine AS runtime

# SPA fallback + reverse proxy to the backend service, SSE-aware.
COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /app/dist /usr/share/nginx/html

EXPOSE 80
