# склад

## запуск

```sh
docker compose up --build -d
curl -i localhost:8000/health
```

## ключи и запись

| таблица | ключ партиции | ключ сортировки | что читаем |
|---|---|---|---|
| inventory_by_product_zone | product_id | zone_id | остатки товара по зонам |
| inventory_by_product | product_id | нет | общий остаток товара |
| inventory_by_zone | zone_id | product_id | товары в зоне |
| zones | zone_id | нет | вместимость и занятые места |
| orders | order_id | нет | статус и позиции заказа |
| processed_events | event_id | нет | обработан ли повтор |

данные хранятся на трёх узлах. Запись и чтение с QUORUM требуют ответ двух узлов. После успешной записи видно новое значение даже при остановке одного узла. Чтение с ONE быстрее, но может вернуть прежний остаток

## новая версия схемы

BACKWARD означает, что consumer с новой схемой может прочитать событие предыдущей версии

1) скопировать файл схемы в `schemas` со следующим номером версии, сохранить имя записи и добавить поле со значением по умолчанию
2) добавить колонку в `db` и обработку поля в consumer
3) выполнить `docker compose up --build -d` для применения миграции и регистрации схемы
4) отправить V1 и V2 командами из сценария 8

## сценарии защиты

```sh
run_id=$(date +%s)
send() { curl -fsS "localhost:8080/events$2" -H 'Content-Type: application/json' -d "$1"; }
item() { send "$(printf '{"event_type":"%s","product_id":"%s","zone_id":"A",%s}' "$1" "$sku" "$2")" "$3"; }
wait_events() {
  until curl -fsS localhost:8080/metrics | grep -q '^consumer_lag{partition="0"} 0[.]0$'; do sleep 1; done
}
sql() { wait_events; docker compose exec -T cassandra-1 cqlsh -k warehouse -e "CONSISTENCY ${2:-QUORUM};
$1;"; }
stock() { sql "SELECT zone_id, available, reserved, supplier_id FROM inventory_by_product_zone WHERE product_id='$sku'"; }
```

### 1 склад и заказ

```sh
sku=$run_id-1
item PRODUCT_RECEIVED '"quantity":100'
stock
sql "SELECT total_available FROM inventory_by_product WHERE product_id='$sku'"
item PRODUCT_RESERVED '"quantity":30'
stock
item PRODUCT_MOVED '"quantity":20,"to_zone":"B"'
stock
item PRODUCT_SHIPPED '"quantity":10'
stock
send "$(printf '{"event_type":"ORDER_CREATED","order_id":"%s","items":[{"product_id":"%s","zone_id":"A","quantity":15}]}' "$sku" "$sku")"
stock
send "$(printf '{"event_type":"ORDER_COMPLETED","order_id":"%s"}' "$sku")"
stock
sql "SELECT status FROM orders WHERE order_id='$sku'"
item PRODUCT_RELEASED '"quantity":30'
item INVENTORY_COUNTED '"quantity":60'
stock
```

### 2 дубль и перезапуск

```sh
sku=$run_id-2
receipt=$(printf '"quantity":50,"timestamp":100,"event_id":"%s"' "$sku")
item PRODUCT_RECEIVED "$receipt"
item PRODUCT_RECEIVED "$receipt"
stock
docker compose restart consumer
item PRODUCT_RECEIVED "$receipt"
stock
docker compose logs --tail 20 consumer
```

### 3 три таблицы

```sh
sku=$run_id-3
item PRODUCT_RECEIVED '"quantity":100'
stock
sql "SELECT total_available FROM inventory_by_product WHERE product_id='$sku'"
sql "SELECT available FROM inventory_by_zone WHERE zone_id='A' AND product_id='$sku'"
```

### 4 старое событие

```sh
sku=$run_id-4
item PRODUCT_RECEIVED '"quantity":100,"timestamp":100'
item PRODUCT_SHIPPED '"quantity":20,"timestamp":105'
item PRODUCT_RECEIVED '"quantity":50,"timestamp":102'
stock
```

### 5 ошибка в DLQ

```sh
sku=$run_id-5
dlq() {
  local tool=$1
  shift
  docker compose exec -T kafka "/opt/kafka/bin/$tool.sh" --bootstrap-server kafka:9092 --topic warehouse-events-dlq "$@"
}
next_offset=$(dlq kafka-get-offsets | cut -d: -f3)
item PRODUCT_SHIPPED '"quantity":-5'
dlq kafka-console-consumer --partition 0 --offset "$next_offset" --max-messages 1 --timeout-ms 15000
item PRODUCT_RECEIVED '"quantity":10'
stock
```

### 6 отключение узла

```sh
sku=$run_id-6
docker compose exec -T cassandra-1 nodetool status
item PRODUCT_RECEIVED '"quantity":200'
stock
docker compose stop cassandra-2
item PRODUCT_SHIPPED '"quantity":50'
query="SELECT total_available FROM inventory_by_product WHERE product_id='$sku'"
sql "$query" ONE
sql "$query" QUORUM
sql "$query" ALL
docker compose start cassandra-2
docker compose exec -T cassandra-1 nodetool status
```

### 7 метрики и алерт

```sh
sku=$run_id-7
curl -i localhost:8000/health
curl -s localhost:8000/metrics
for i in 1 2 3 4 5; do
  item PRODUCT_RECEIVED '"quantity":1'
  item PRODUCT_SHIPPED '"quantity":1'
done
wait_events
curl -s localhost:8000/metrics
docker compose stop consumer
for i in 1 2 3 4 5 6; do item PRODUCT_RECEIVED '"quantity":1'; done
curl -s localhost:8080/metrics
sleep 15
curl -s localhost:9090/api/v1/alerts
docker compose start consumer
wait_events
curl -s localhost:8080/metrics
stock
```

[Grafana](http://localhost:3000/d/warehouse)

### 8 две версии Avro

```sh
sku=$run_id-v1
item PRODUCT_RECEIVED '"quantity":1' '?version=1'
stock
sku=$run_id-v2
item PRODUCT_RECEIVED '"quantity":1,"supplier_id":"SUP-001"' '?version=2'
stock
curl -s localhost:8081/subjects/ProductReceived/versions
```
