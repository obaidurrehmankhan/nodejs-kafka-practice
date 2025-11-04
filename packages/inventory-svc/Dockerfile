FROM node:20-alpine AS base
WORKDIR /app

COPY package.json pnpm-lock.yaml* pnpm-workspace.yaml tsconfig.base.json ./
COPY packages/common/package.json packages/common/
COPY packages/$svc/package.json packages/$svc/
RUN npm install -g pnpm@8.15.0 && pnpm install --frozen-lockfile --filter @node-kafka/common --filter @node-kafka/$svc...

COPY . .
RUN pnpm --filter @node-kafka/common build && pnpm --filter @node-kafka/$svc build

FROM node:20-alpine
WORKDIR /app
COPY --from=base /app/packages/$svc/dist ./dist
COPY --from=base /app/packages/$svc/package.json ./package.json
COPY --from=base /app/packages/common/dist ../common/dist
COPY --from=base /app/packages/common/package.json ../common/package.json
RUN npm install -g pnpm@8.15.0 && pnpm install --prod --filter @node-kafka/$svc...
ENV NODE_ENV=production
CMD ["node", "dist/index.js"]
