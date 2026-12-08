FROM node:22-slim@sha256:be979e5523c76fa4d5ca4ebd3099078f220aa47ec39c48ad5b5df9314debd6eb AS workspace
WORKDIR /app
COPY package.json package-lock.json ./
COPY common/package.json common/
COPY services/ingest/package.json services/ingest/
COPY services/ai-worker/package.json services/ai-worker/
COPY services/escalation/package.json services/escalation/
COPY services/dashboard/package.json services/dashboard/

FROM workspace AS build
RUN npm ci
COPY tsconfig.base.json ./
COPY common/ common/
COPY services/ai-worker/ services/ai-worker/
RUN npm run build -w common && npm run build -w services/ai-worker

FROM workspace AS runtime
ENV NODE_ENV=production
RUN npm ci --omit=dev
COPY --from=build /app/common/dist common/dist
COPY --from=build /app/services/ai-worker/dist services/ai-worker/dist
USER node
CMD ["node", "services/ai-worker/dist/index.js"]
