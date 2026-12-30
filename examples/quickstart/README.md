# Try walferry in five minutes

You need Git and Docker with Compose. Nothing is built: the first start downloads Postgres, Kafka and walferry.

```sh
git clone https://github.com/debrajrout/walferry.git
cd walferry/examples/quickstart
docker compose up -d
```

## Watch the topic

This keeps running and prints each change as it arrives. Stop it with Ctrl+C. If you are very quick, Kafka first prints a
warning about metadata, because the topic does not exist yet. That is fine.

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
  --topic shop.public.orders --from-beginning --isolation-level read_committed
```

The two rows that were in the table before come first. Each one is a long line of JSON. These are the parts to look at:

```text
{"before":null,"after":{"id":1,"customer":"Ada","status":"paid","amount":"12.50"}, ... "op":"r", ...}
{"before":null,"after":{"id":2,"customer":"Ben","status":"new","amount":"7.00"}, ... "op":"r", ...}
```

`op` says what happened: `r` is a row that was already there, `c` a new row, `u` an update and `d` a delete.

## Change a row

Open a second terminal in the same folder, change something, and the first terminal shows it:

```sh
docker compose exec postgres psql -U postgres shop -c "update orders set status = 'paid' where customer = 'Ben'"
```

```text
{"before":null,"after":{"id":2,"customer":"Ben","status":"paid","amount":"7.00"}, ... "op":"u", ...}
```

## Crash it

Kill walferry, add a row while it is down, and start it again. It goes on where it stopped, so Chioma arrives a few
seconds later, and only once:

```sh
docker compose kill walferry
docker compose exec postgres psql -U postgres shop -c "insert into orders (customer, status) values ('Chioma', 'new')"
docker compose start walferry
```

## Look inside, and clean up

`curl localhost:8080/status` shows how walferry is doing, and `docker compose logs walferry` what it did.

Remove everything, including the demo data, with `docker compose down -v`.

**If port 8080 is already in use**, start with `WALFERRY_PORT=8081 docker compose up -d`, and ask port 8081 for the status.

**To try your own build**, run `docker build -t walferry:dev ../..`, then `WALFERRY_IMAGE=walferry:dev docker compose up -d`.
