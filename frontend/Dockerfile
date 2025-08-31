FROM node:20-alpine AS build
WORKDIR /app
COPY package*.json ./
RUN npm install
COPY . .

# Build-time vars → ENV (Vite picks these up)
ARG VITE_AUTH_URL VITE_TODO_URL VITE_REPORT_URL VITE_ADMIN_URL VITE_BACKEND_VERSION_PREFIX
ENV VITE_AUTH_URL=${VITE_AUTH_URL} \
    VITE_TODO_URL=${VITE_TODO_URL} \
    VITE_REPORT_URL=${VITE_REPORT_URL} \
    VITE_ADMIN_URL=${VITE_ADMIN_URL} \
    VITE_BACKEND_VERSION_PREFIX=${VITE_BACKEND_VERSION_PREFIX}

RUN npm run build

FROM node:20-alpine AS runtime
WORKDIR /app
RUN npm i -g serve@14
COPY --from=build /app/dist /app/dist
EXPOSE 5173
CMD ["serve","-s","dist","-l","5173"]
