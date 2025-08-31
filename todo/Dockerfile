# ---------- deps ----------
FROM node:22-alpine AS deps
WORKDIR /app
COPY package.json ./
RUN npm config set audit false fund false \
 && npm install --omit=dev \
 && npm cache clean --force

# ---------- runner ----------
FROM node:22-alpine AS runner
WORKDIR /app
ENV NODE_ENV=production
USER node

COPY --from=deps /app/node_modules /app/node_modules
COPY --chown=node:node package.json ./package.json
COPY --chown=node:node todo.js ./todo.js

EXPOSE 8002
CMD ["node","todo.js"]
