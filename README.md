Task:

1. MySQL 8 configured in Docker.
    * ~~username+pass~~
    * ~~volume for schema~~
    * ~~create user for debezium~~
    * ~~configure health-check~~
2. Apache Kafka broker in Docker.
    * ~~configure environemnt~~
    * ~~configure healthcheck~~
3. All DB operation(update, insert, delete) sent to kafka using CDC Debezium
    kafka connect with Debezium MySQL connector configured to capture changes into kafka
    kafka connect must be included and properly configured in docker-compose.yaml
    * ~~configure connect~~
    * ~~configure connect init to auto connect it to DB~~
Part2:
1. Set up consumer in Node.js to consume changes from kafka. process the changes and log them in json. f.e message increase prometheus counter(tablename - operations)
    * ~~set up the consumer.js~~
    * ~~set up package.json~~
    * ~~set up Dockerfile~~
    * ~~Adjust the docker-compose~~
2. Dockerized Elasticsearch, log collector, Grafana(configured automatically) with dashboard with raw list of events in CDC from elasticsearch, and a pie chart-updates in the last hour, split by operation type from prometheus.


Instructions:
MySQL is created with default values unless .env exists with different values.
MYSQL_ROOT_PASSWORD
MYSQL_USER
MYSQL_PASSWORD

DEBEZIUM_USER
DEBEZIUM_PASS


choices:
1. filebeat since its from elastic as well.
2. debezium-user.sh since .sh can read env variables
3. chose to not use environemnt files for services for simpler visibility(All in one file)
4. credentials are in .env, in prod would probably use github secret manager or something