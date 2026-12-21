FROM node:22-alpine

WORKDIR /app

COPY package*.json ./

RUN npm ci --omit=dev

COPY consumer.js .

USER node

EXPOSE 65530

CMD ["node", "consumer.js"]