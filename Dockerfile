FROM node:22-alpine AS build
WORKDIR /app
COPY package*.json ./
RUN npm ci
COPY tsconfig*.json index.ts ./
COPY src ./src
COPY public ./public
COPY scripts ./scripts
RUN npm run build

FROM node:22-alpine AS runtime
WORKDIR /app
ENV NODE_ENV=production \
    HOST=0.0.0.0 \
    TCP_HOST=0.0.0.0 \
    UPLOAD_DIR=/data/uploads \
    TCP_INGEST_DIR=/data/tcp-ingest
COPY package*.json ./
RUN npm ci --omit=dev && npm cache clean --force
COPY --from=build /app/dist ./dist
RUN addgroup -S byteflow \
    && adduser -S byteflow -G byteflow \
    && mkdir -p /data/uploads /data/tcp-ingest \
    && chown -R byteflow:byteflow /data
USER byteflow
EXPOSE 3000 9000
VOLUME ["/data"]
CMD ["node", "dist/index.js"]
