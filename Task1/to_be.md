# TO-BE — целевая архитектура Fast Cargo (12 месяцев)

**Версия:** 1.0 · Референс: [plan.md](./plan.md) · Схема: [diagrams/to_be_12m.puml](./diagrams/to_be_12m.puml)

---

## 1. Архитектурный стиль

**Событийно-ориентированная микросервисная архитектура** с паттерном **Database-per-Service**.
Интеграция между доменами — через **Event Bus (Kafka)** с паттернами **Transactional Outbox** и **Saga**.
Распределённые блокировки СУБД и междоменные JOIN — запрещены.

---

## 2. Домены (Database-per-Service)

| Домен                 | Ответственность                                          | Своя БД          |
|-----------------------|----------------------------------------------------------|------------------|
| **Orders Service**    | Жизненный цикл заказа, публикация `OrderCreated`.        | `orders_db`      |
| **Warehouse Service** | Приёмка, хранение, сборка, `ShipmentReady`.              | `wh_db`          |
| **Delivery Service**  | Назначение курьеров, рейсы, GPS-координаты.              | `del_db`         |
| **Finance Service**   | Счета, статусы оплаты, закрывающие акты.                 | `fin_db`         |
| **EDI Service**       | ORDERS / DESADV / INVOIC, SLA с сетями.                  | `edi_db`         |
| **IoT Ingest**        | Поток телематики GPS/ГЛОНАСС, до 3000 RPS.               | TSDB             |
| **CRM Omnichannel**   | Чат-боты и операторы, история заказов.                   | `crm_db`         |
| **Payment Adapter**   | Изолированный контур платежей (СБП, эквайринг), PCI DSS. | без хранения PAN |
| **PII Vault**         | Физическая изоляция ПДн (паспорт, телефон, email).       | `pii_db`         |

---

## 3. Стратегия декомпозиции монолита

### 3.1 Strangler Fig

1. Новый сервис разворачивается рядом с монолитом; данные дублируются через Outbox + CDC.
2. API Gateway (feature flag) переключает трафик на новый сервис для части клиентов (canary).
3. Dual-write через Outbox на переходный период.
4. Cutover per domain с откатом за 5 минут.
5. Decommission старого модуля после паритета и стабилизации.

### 3.2 Anti-Corruption Layer (ACL)

Новые сервисы **не обращаются** к `operational` напрямую. Только через **ACL-адаптеры**, транслирующие legacy-модель в
canonical-модель домена.

### 3.3 Миграция данных (Database-per-Service)

| Шаг                 | Действие                                                                                                      |
|---------------------|---------------------------------------------------------------------------------------------------------------|
| **1. Dual-write**   | Монолит пишет в `operational`; Outbox-коннектор публикует события; новый сервис пишет в свою БД.              |
| **2. Backfill**     | Исторические данные переносятся батчами; сверка count/sum по ключам.                                          |
| **3. Verification** | Reconciliation-джоб: `orders_db` ↔ `operational` (count, sum, checksum). Расхождение > 0 → блокирует cutover. |
| **4. Cutover**      | Feature flag: read/write в новый сервис, монолит — read-only для этого домена.                                |
| **5. Decommission** | После 30 дней стабильности — drop старой схемы.                                                               |

### 3.4 Canonical event schema

Все события — по единой схеме **Avro / JSON Schema** + **Schema Registry** (Apicurio или Confluent). Изменения — только
backward-compatible.

---

## 4. Ключевые паттерны

### 4.1 EDI: orchestration (Temporal) + правило выставления счёта

**Обоснование:** цепочка `ORDERS → DESADV → INVOIC` — детерминированный длинный процесс с компенсациями и требованием
центрального статуса для SLA. Хореография плохо мониторится; выбираем **orchestration через Temporal (OSS)** (или
Camunda 8 при необходимости BPMN).

**Workflow `EdiDocumentWorkflow`:**

1. Получает `ORDERS`.
2. **Ждёт `ShipmentReady`** (подтверждение отгрузки) от Warehouse.
3. **Только после `ShipmentReady`** вызывает Finance для создания `INVOIC`. **Счёт не выставляется без товара на
   складе.**
4. **Повторный `DESADV`** обрабатывается идемпотентно: `desadv_id` используется как `idempotency_key` в dedup-store
   (Redis / `processed_messages`). Повторная доставка не создаёт дубль `INVOIC`.
5. Компенсации: если Finance не может выставить `INVOIC`, workflow запускает компенсирующее событие для Warehouse
   (резерв снимается) и уведомляет EDI.

**Почему это соответствует критерию 2 штаба:** orchestration не использует распределённые блокировки СУБД и междоменные
JOIN; согласованность достигается через workflow-состояние и компенсации.

### 4.2 IoT: стабильность потокового приёма

- **IoT Ingest** физически изолирован от транзакционного контура (отдельный сервис + TSDB).
- Kafka с партиционированием по `vehicle_id`, retention с запасом.
- Плановые работы на Warehouse/Finance не влияют на приём телематики.

### 4.3 152-ФЗ: изоляция ПДн

- **PII Vault** — отдельный сервис + отдельная `pii_db`.
- Внутренние домены работают с **UUID-токеном** клиента.
- Data API PII Vault выдаёт только разрешённые поля по роли, логирует каждый запрос.
- В DWH — только маскированные/токенизированные поля.

### 4.4 PCI DSS: изоляция платёжного контура

- **Payment Adapter** — изолированный модуль, интеграция с банком-эквайером.
- Сценарий: **redirect / безопасный виджет** на фронтенде.
- **PAN не попадает в контур FC**, PCI DSS-скоуп минимизирован.
- Публикует `PaymentSucceeded` / `PaymentFailed` в Event Bus.

---

## 5. Idempotency (at-least-once → exactly-once эффект)

| Компонент           | Реализация                                                                                                                                |
|---------------------|-------------------------------------------------------------------------------------------------------------------------------------------|
| **Idempotency key** | В каждом событии — `idempotency_key` (UUID или `{domain}:{aggregate_id}:{version}`).                                                      |
| **Dedup-store**     | **Redis** (TTL ≥ retention Kafka, обычно 7 дней) ИЛИ таблица `processed_messages(idempotency_key, processed_at)` в БД домена.             |
| **Алгоритм**        | Перед обработкой: `SETNX idempotency_key` (Redis) или `INSERT ... ON CONFLICT DO NOTHING` (SQL). Если ключ есть — сообщение пропускается. |
| **Атомарность**     | Запись в dedup-store + бизнес-изменение — в одной транзакции домена (Transactional Inbox).                                                |
| **Retention**       | TTL dedup-store ≥ retention Kafka-топика.                                                                                                 |

**Гарантия:** даже при повторной доставке события бизнес-эффект применяется **ровно один раз**. Для EDI повторный
`DESADV` обрабатывается по `desadv_id`.

---

## 6. Безопасность Event Bus

| Мера                     | Реализация                                                                                                                                    |
|--------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------|
| **mTLS между сервисами** | Клиентские сертификаты (SPIFFE / Vault PKI). Plaintext запрещён.                                                                              |
| **SASL/SCRAM + ACL**     | `cdc.raw.*` — доступ **только** PII-masker и Security-team; `dwh.masked.*` — DWH-коннектор и аналитика. `payment.*` — только Payment Adapter. |
| **Шифрование в покое**   | Disk encryption; для `pii.*` и `payment.*` — KMS envelope encryption.                                                                         |
| **Schema Registry**      | Проверка совместимости; публикация без валидной схемы невозможна.                                                                             |
| **Audit-log**            | Kafka audit-log + NetworkPolicy (Calico/Cilium).                                                                                              |
| **Квоты**                | Per-client quotas на продюсеров.                                                                                                              |
| **Секреты**              | HashiCorp Vault (OSS), автоматическая ротация.                                                                                                |

---

## 7. DR: RPO / RTO по доменам

| Домен                            | RPO                             | RTO          | Механизм                                                                                                                       |
|----------------------------------|---------------------------------|--------------|--------------------------------------------------------------------------------------------------------------------------------|
| **Orders / Warehouse / Finance** | **≤ 5 мин**                     | **≤ 30 мин** | PostgreSQL streaming replication (sync replica в другой AZ), WAL archiving, автоматический failover (Patroni / CloudNativePG). |
| **Payment Adapter**              | **≤ 1 мин**                     | **≤ 10 мин** | Stateless + банк-эквайер как источник истины; сессия в Redis (реплика).                                                        |
| **IoT Ingest**                   | **≤ 1 мин**                     | **≤ 5 мин**  | Kafka RF=3, `min.insync.replicas=2`, TSDB с репликацией.                                                                       |
| **PII Vault**                    | **≤ 5 мин**                     | **≤ 30 мин** | Как транзакционные + KMS-шифрование.                                                                                           |
| **EDI Service**                  | **≤ 1 мин**                     | **≤ 10 мин** | Stateless; состояние workflow — в Temporal (персистентное).                                                                    |
| **DWH-поток**                    | **≤ 5 с** (восстановление лага) | **≤ 15 мин** | Kafka retention 7 дней; replay из топика.                                                                                      |

**DR-регион:** cold standby; ежегодное учение failover.

---

## 8. Capacity planning

| Поток              | RPS (пик) | Avg msg | Throughput | Партиции Kafka       | Storage / сутки   |
|--------------------|-----------|---------|------------|----------------------|-------------------|
| **Orders events**  | 200       | 2 KB    | ~0.4 MB/s  | 12                   | ~35 GB            |
| **IoT telemetry**  | 3000      | 200 B   | ~0.6 MB/s  | 24 (по `vehicle_id`) | ~50 GB (TSDB hot) |
| **EDI documents**  | 50        | 10 KB   | ~0.5 MB/s  | 6                    | ~4 GB             |
| **DWH stream**     | 3250      | 1 KB    | ~3.3 MB/s  | 24                   | ~280 GB           |
| **Payment events** | 100       | 1 KB    | ~0.1 MB/s  | 6                    | ~8 GB             |

**Kafka:** 3 брокера × 24 партиции × RF=3 — запас ×3 от 3000 RPS. Retention 7 дней → ~2.3 TB raw (с RF=3 → ~7 TB).

**TSDB (IoT):** 3 ноды, retention 90 дней hot + 1 год cold (S3). Сжатие ~10×.

**PostgreSQL (per domain):** `orders_db` ~500 GB, `fin_db` ~200 GB, `wh_db` ~300 GB. Sync-replica в другой AZ.

---

## 9. Наблюдаемость

- Prometheus + Grafana: consumer lag, replication lag, p95 API, error rate.
- OpenTelemetry: сквозной трейсинг EDI (Temporal) и PII Data API.
- **End-to-end DWH lag** — см. [Task3/kpi_dashboard.md](../Task3/kpi_dashboard.md) KPI №3.

---

## 10. Соответствие критериям Архитектурного штаба

| Критерий                           | Как закрыт                                                                                                                 |
|------------------------------------|----------------------------------------------------------------------------------------------------------------------------|
| **1. Стабильность IoT (3000 RPS)** | IoT Ingest + TSDB физически изолированы; Kafka RF=3, партиционирование по `vehicle_id`.                                    |
| **2. Консистентность EDI**         | Outbox + Saga-orchestration (Temporal); `INVOIC` только после `ShipmentReady`; идемпотентность `DESADV` через dedup-store. |
| **3. 152-ФЗ**                      | PII Vault, физическая изоляция, Data API с UUID, маскирование до DWH.                                                      |
| **4. PCI DSS**                     | Изолированный Payment Adapter, redirect/widget, PAN вне контура.                                                           |
| **Масштабируемость ×10**           | Database-per-Service, HPA k8s, горизонтальное масштабирование consumer-групп.                                              |
| **Доступность 99.95%**             | Multi-AZ, RPO/RTO-план (§7), RF=3, идемпотентность.                                                                        |
| **Аналитика ≤ 5 с**                | Потоковая доставка через Kafka + DWH-коннектор; метрика от коммита до DWH.                                                 |