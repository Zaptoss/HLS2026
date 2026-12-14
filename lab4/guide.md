
```
docker compose stop mongo-3

docker compose exec -T mongo-1 mongosh --quiet \
  'mongodb://localhost:27017,localhost:27018/lab4?replicaSet=lab4' \
  --eval '
    const started = Date.now();
    print("Waiting for confirmation from 3 nodes...");
    const result = db.replication_demo.insertOne(
      { scenario: "manual-w3" },
      { writeConcern: { w: 3, wtimeout: 0 } }
    );
    printjson({ elapsedMs: Date.now() - started, result });
  '
```

```
docker compose start mongo-3
```


```
docker compose stop mongo-3
```

```
docker compose exec mongo-1 mongosh --quiet \
  'mongodb://localhost:27017,localhost:27018,localhost:27019/lab4?replicaSet=lab4'
```

```
const id = "manual-w3-timeout-" + Date.now();

db.replication_demo.insertOne(
  { _id: id },
  { writeConcern: { w: 3, wtimeout: 2500 } }
);
```

```
db.replication_demo.find({ _id: id }).readConcern("local").toArray();

db.replication_demo.find({ _id: id }).readConcern("majority").toArray();
```

```
docker compose start mongo-3
```

```
docker compose exec -T mongo-2 mongosh --quiet "mongodb://localhost:27017,localhost:27018,localhost:27019/lab4?replicaSet=lab4&serverSelectionTimeoutMS=30000" \
  --eval 'print(db.hello().primary)'

docker compose stop mongo-1

docker compose exec -T mongo-2 mongosh --quiet "mongodb://localhost:27017,localhost:27018,localhost:27019/lab4?replicaSet=lab4&serverSelectionTimeoutMS=30000" \
  --eval 'print(db.hello().primary)'

```

```
docker compose exec -T mongo-2 mongosh --quiet "mongodb://localhost:27017,localhost:27018,localhost:27019/lab4?replicaSet=lab4&serverSelectionTimeoutMS=30000" --eval "
  const primary = db.hello().primary;
  printjson(db.replication_demo.insertOne(
    { _id: 'manual-new-leader', writtenOn: primary },
    { writeConcern: { w: 'majority', wtimeout: 5000 } }
  ));
  "
```

```
docker compose start mongo-1
```

```
docker compose exec -T mongo-1 mongosh --quiet \
  'mongodb://localhost:27017/lab4?directConnection=true&readPreference=secondaryPreferred' \
  --eval "
    const hello = db.hello();
    printjson({ node: hello.me, secondary: hello.secondary, primary: hello.primary });
    printjson(db.replication_demo.findOne({ _id: 'manual-new-leader' }));
  "
```
