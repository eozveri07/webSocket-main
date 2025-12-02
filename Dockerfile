FROM node:20-alpine

WORKDIR /app

COPY package*.json yarn.lock ./

RUN yarn install --production --frozen-lockfile

COPY . .

EXPOSE 3000

ENV PORT=3000
ENV NODE_ENV=production

USER node

CMD ["node", "server.js"]

