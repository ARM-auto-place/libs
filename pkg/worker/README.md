# worker

Общие воркер-примитивы для сервисов монетизации.

## Компоненты

### `reader-worker.go` — `TickerWorker` (батчевая обработка, рекомендуемый)

`NewReaderWorker[Req, Res]` возвращает `TickerWorker`. На каждом тике он читает
батч элементов (`reader.Read`), обрабатывает каждый элемент и пишет результат.

- Если передан `getTransaction`, весь батч выполняется внутри **одной
  постгрес-транзакции**: элементы читаются (например, `FOR UPDATE SKIP LOCKED`),
  обрабатываются и записываются, после чего транзакция коммитится один раз.
  При ошибке транзакция откатывается.
- Параллелизм контролируется `WorkerCount`: у каждого воркера своя
  транзакция и свой батч. **Внутри одной транзакции батч обрабатывается
  последовательно** — соединение pgx не потокобезопасно, иначе падает с
  `Watch already in progress`.
- Без транзакции батч обрабатывается конкурентно (по одной горутине на
  элемент).

Релевантные типы: `Reader`, `Processor`, `Writer` (см. `interfaces.go`),
`ReaderWorkerParams`.

#### Конструктор `NewReaderWorker`

```go
func NewReaderWorker[Req any, Res any](
    m *metrics.WorkerMetrics,
    params ReaderWorkerParams,
    getTransaction func(ctx context.Context, isMaster bool) (pgx.Tx, error),
) TickerWorker[Req, Res]
```

| Параметр | Что делает |
|---|---|
| `m` | Метрики воркера (`metrics.WorkerMetrics`). Если `nil` — используется no-op реализация, метрики не собираются. |
| `params` | Настройки воркера (см. таблицу `ReaderWorkerParams` ниже). |
| `getTransaction` | Фабрика транзакции БД. Если `nil` — воркер работает без транзакции и обрабатывает батч конкурентно. Если передан — каждый батч выполняется в одной транзакции, элементы обрабатываются последовательно. |

##### Поля `ReaderWorkerParams`

| Поле | Что делает |
|---|---|
| `Logger` | Логгер воркера (`*zerolog.Logger`). |
| `Ticker` | Тикер, по которому запускается обработка батчей (`*time.Ticker`). |
| `BatchSize` | Максимальное количество элементов, читаемых за один тик. |
| `WorkerType` | Имя воркера — используется как имя метрики (`name`-label). |
| `WorkerCount` | Количество параллельных воркеров. Каждый воркер получает свою транзакцию (если `getTransaction` передан) и свой батч. По умолчанию `1`. |
| `RunImmediately` | Запускать ли первую обработку сразу (без ожидания первого тика). |
| `ContextTimeout` | Общий таймаут на один тик. |
| `ItemProcessTimeout` | Таймаут на обработку одного элемента. Если `0` — берётся значение `ContextTimeout`. |

### `poll_worker/*` — батчевый poll-воркер на franz-go

Батчевое чтение из Kafka (franz-go) с опциональной транзакцией pgx на каждое
сообщение. См. [`poll_worker/README.md`](poll_worker/README.md).

### `sleep_manager.go` + `asgard/` — `SleepManager` (сон/пробуждение воркеров на лету)

`SleepManager` позволяет ставить отдельные воркеры в режим «сна» (pause) на лету — по переключателям, которые приходят из внешнего источника (например, из атрибута Asgard). Он поллит источник по заданному интервалу и на изменения флага вызывает `Sleep()`/`WakeUp()` у соответствующего воркера.

#### Интерфейсы

```go
// Sleepable — воркер, который можно усыпить/разбудить.
type Sleepable interface {
    Name() string
    Sleep()
    WakeUp()
}

// WorkerSwitchesSource — источник переключателей.
// true = воркер работает (awake), false = воркер спит.
type WorkerSwitchesSource interface {
    GetWorkerSwitches(ctx context.Context) (map[string]bool, error)
}
```

`Sleepable` уже реализуют:
- `TickerWorker` (`reader-worker.go`) — в спящем режиме пропускает новые тики; текущий батч дообрабатывается (мягкий сон, без жёсткого прерывания).
- `*pollWorker` (`poll_worker/poll-worker.go`) — в спящем режиме не вызывает `batchTick` и не читает из Kafka; состояние перепроверяется раз в секунду.

#### Настройка `SleepManager`

```go
mgr := worker.NewSleepManager(source, 10*time.Second)
mgr.Add(tickerWorker)  // tickerWorker реализует worker.Sleepable
mgr.Add(pollWorker)
mgr.Start(ctx)         // запускает фоновый поллинг
// ...
mgr.Stop()             // или отменить ctx
```

| Метод | Что делает |
|---|---|
| `NewSleepManager(src WorkerSwitchesSource, pollInterval time.Duration)` | Создаёт менеджер. `pollInterval` — как часто опрашивать источник. |
| `Add(s Sleepable)` | Регистрирует воркер по `s.Name()`. Воркер стартует в состоянии «работает». |
| `Remove(name string)` | Снимает воркер с управления. |
| `Start(ctx context.Context) error` | Запускает фоновый поллинг. При старте сразу применяет текущие переключатели, затем опрашивает по `pollInterval`, пока `ctx` не отменён. |
| `Stop()` | Останавливает фоновый поллинг. |

Семантика:
- Ключ в карте переключателей = `worker.Name()`; `true` = разбудить, `false` = усыпить.
- Если ключа нет в очередном снепшоте — состояние воркера **не меняется** (уснувший остаётся спящим).
- Состояние по умолчанию (до первого переключателя) — воркер работает.

> ⚠️ Для `TickerWorker` ключом переключателя является `params.WorkerType`, т.к. `Name()` возвращает именно `WorkerType`. Убедитесь, что тумблер в источнике назван так же.

#### Готовый источник из Asgard (`pkg/worker/asgard`)

Реализация `WorkerSwitchesSource`, которая читает тумблеры из **глобального** атрибута Asgard
(scope `monetization`, атрибут `workersToggleSwitches`, `userID=nil` и `key=nil` — атрибут не привязан к пользователю/ключу).
Значение атрибута — JSON-объект `{"<имя_воркера>": bool}`.

```go
import (
    abac "gitlab.wildberries.ru/clients/portals/abac.git/pkg/clients/abac"
    "github.com/ARM-auto-place/libs/pkg/worker/asgard"
)

abacClient := abac.New("https://...", abac.DecodeError(...)).ABACV2() // *abac.ClientABACV2
source := asgard.NewAsgardWorkerSwitchesSource(abacClient)
// опционально переопределить скоуп/имя атрибута:
// source := asgard.NewAsgardWorkerSwitchesSource(abacClient, asgard.WithScope("other"), asgard.WithAttributeName("custom"))

mgr := worker.NewSleepManager(source, 10*time.Second)
```

`AsgardWorkerSwitchesSource` принимает узкий интерфейс `AttributeGetter`
(`GetAttribute(ctx, scope, userID, key, attributeName)`), который удовлетворяет `*abac.ClientABACV2`,
поэтому его легко подменить заглушкой в тестах. Атрибут отсутствует или `nil` → источник возвращает пустую карту
(все воркеры по умолчанию работают).

### `poll-worker.go` — LEGACY poll-воркер (confluent-kafka) — не использовать в новом коде

Оставлен только для обратной совместимости. Он тянет **одно сообщение** за тик
через confluent-kafka, не использует транзакции БД и заменён на
`reader-worker.go` или саб-пакет `poll_worker/`.

### Остальные файлы

- `interfaces.go` — базовые интерфейсы (`Reader`, `Processor`, `Writer`,
  `TickerWorker`, `Poller`, `PollWorker`, `ReaderWorkerParams`, `Message`).
- `kafka-poller.go` — Kafka poller (confluent-kafka) для legacy-воркера.
- `poll-worker-dl.go` — хелперы dead-letter для legacy-воркера.
- `nil-writer.go` — no-op `Writer`.
- `worker_test.go` — ручные smoke-тесты.