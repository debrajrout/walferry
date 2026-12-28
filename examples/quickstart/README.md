# Try walferry in five minutes

You need Docker with Compose. The first start builds walferry, which takes a few minutes.

```sh
cd examples/quickstart
docker compose up -d --build
```

Read the topic. The two rows that were there before come first (`"op":"r"`):

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
  --topic shop.public.orders --from-beginning --isolation-level read_committed
```

In a second terminal, change something and watch it arrive:

```sh
docker compose exec postgres psql -U postgres shop -c "update orders set status = 'paid' where customer = 'Ben'"
```

Now stop walferry, change more rows, and start it again. It goes on where it stopped:

```sh
docker compose kill walferry
docker compose exec postgres psql -U postgres shop -c "insert into orders (customer, status) values ('Chioma', 'new')"
docker compose start walferry
```

`curl localhost:8080/status` shows how it is doing. Remove everything with `docker compose down -v`.
