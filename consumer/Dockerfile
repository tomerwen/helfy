#Need to create the NodeJS consumer
FROM node:22-alpine

WORKDIR /usr/src/app

ENV NODE_ENV=production \
    KAFKA_BROKERS=kafka:19092 \
    KAFKA_CLIENT_ID=node-consumer \
    KAFKA_GROUP_ID=consumer-group-1 \
    KAFKA_TOPIC=events


USER node

CMD ["node", "consumer.js"]